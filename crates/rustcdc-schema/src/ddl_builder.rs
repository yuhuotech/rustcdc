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

fn unwrap_balanced_parens(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim();
        if !(trimmed.starts_with('(') && trimmed.ends_with(')')) {
            return trimmed;
        }
        let bytes = trimmed.as_bytes();
        let mut depth = 0usize;
        let mut in_quote = false;
        let mut wraps_entire = true;
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if in_quote {
                if b == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    in_quote = false;
                }
                i += 1;
                continue;
            }
            match b {
                b'\'' => in_quote = true,
                b'(' => depth += 1,
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && i + 1 < bytes.len() {
                        wraps_entire = false;
                        break;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        if wraps_entire && depth == 0 && !in_quote {
            s = &trimmed[1..trimmed.len() - 1];
        } else {
            return trimmed;
        }
    }
}

/// Strips a top-level PostgreSQL `::type` cast outside single quotes and parentheses.
fn strip_top_level_pg_cast(s: &str) -> &str {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_quote = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_quote {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_quote = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b':' if depth == 0 && i + 1 < bytes.len() && bytes[i + 1] == b':' => {
                return s[..i].trim();
            }
            _ => {}
        }
        i += 1;
    }
    s.trim()
}

fn unquote_sql_single_quoted(s: &str) -> Option<String> {
    let body = s
        .strip_prefix("N'")
        .or_else(|| s.strip_prefix("n'"))
        .or_else(|| s.strip_prefix('\''))?;
    let inner = body.strip_suffix('\'')?;
    // Ensure all internal single quotes are properly doubled (`''`).
    let bytes = inner.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                i += 2;
                continue;
            }
            return None;
        }
        i += 1;
    }
    Some(inner.replace("''", "'"))
}

fn is_plain_number_literal(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() {
        return false;
    }
    let rest = t
        .strip_prefix('+')
        .or_else(|| t.strip_prefix('-'))
        .unwrap_or(t);
    if rest.is_empty() {
        return false;
    }
    let mut seen_digit = false;
    let mut seen_dot = false;
    for b in rest.bytes() {
        if b.is_ascii_digit() {
            seen_digit = true;
        } else if b == b'.' && !seen_dot {
            seen_dot = true;
        } else {
            return false;
        }
    }
    seen_digit
}

fn is_now_like_expr(upper: &str) -> bool {
    matches!(
        upper,
        "NOW()"
            | "CURRENT_TIMESTAMP"
            | "CURRENT_TIMESTAMP()"
            | "LOCALTIMESTAMP"
            | "LOCALTIMESTAMP()"
            | "TRANSACTION_TIMESTAMP()"
            | "STATEMENT_TIMESTAMP()"
            | "CLOCK_TIMESTAMP()"
            | "GETDATE()"
            | "SYSDATETIME()"
            | "GETUTCDATE()"
            | "SYSUTCDATETIME()"
    ) || (upper.starts_with("CURRENT_TIMESTAMP(") && upper.ends_with(')'))
        || (upper.starts_with("LOCALTIMESTAMP(") && upper.ends_with(')'))
}

enum NormalizedDefault {
    SqlNull,
    CurrentTimestamp { on_update: bool },
    Literal(String),
    MysqlExpr(String),
    Skip,
}

fn normalize_column_default(
    raw_def: &str,
    col: &ColumnSchema,
    source_engine: EngineType,
) -> NormalizedDefault {
    let trimmed = raw_def.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "NULL" {
        return NormalizedDefault::SqlNull;
    }
    if upper.starts_with("CURRENT_TIMESTAMP") {
        return NormalizedDefault::CurrentTimestamp {
            on_update: upper.contains("ON UPDATE"),
        };
    }

    let col_dt = col.data_type.trim().to_ascii_lowercase();
    let is_heterogeneous = !matches!(
        source_engine,
        EngineType::Mysql | EngineType::Oceanbase | EngineType::Doris
    );

    if is_heterogeneous {
        let mut cur = trimmed;
        for _ in 0..4 {
            let unwrapped = unwrap_balanced_parens(cur);
            let uncased = strip_top_level_pg_cast(unwrapped);
            if uncased == cur {
                break;
            }
            cur = uncased;
        }
        let cur_upper = cur.to_ascii_uppercase();
        if cur_upper == "NULL" {
            return NormalizedDefault::SqlNull;
        }
        if is_now_like_expr(&cur_upper) {
            return NormalizedDefault::CurrentTimestamp { on_update: false };
        }
        if let Some(unquoted) = unquote_sql_single_quoted(cur) {
            return NormalizedDefault::Literal(unquoted);
        }
        if parse_mysql_bit_literal(cur).is_some() {
            return NormalizedDefault::Literal(cur.to_string());
        }
        if cur_upper == "TRUE" || cur_upper == "FALSE" {
            return NormalizedDefault::Literal(cur.to_ascii_lowercase());
        }
        if is_plain_number_literal(cur) {
            return NormalizedDefault::Literal(cur.to_string());
        }
        // Drop engine-specific expressions (e.g. PG nextval(...), MSSQL newid(), timezone(...))
        if cur.contains('(') || cur.contains(')') || cur.contains("::") || col.default_is_expr {
            return NormalizedDefault::Skip;
        }
        return NormalizedDefault::Literal(cur.to_string());
    }

    // MySQL / OceanBase / Doris sources
    if upper == "NOW()"
        && (col.default_is_expr
            || matches!(
                col_dt.as_str(),
                "datetime" | "datetimev2" | "timestamp" | "date" | "datev2"
            ))
    {
        return NormalizedDefault::CurrentTimestamp { on_update: false };
    }
    if col.default_is_expr {
        if source_engine.is_mysql_protocol() {
            return NormalizedDefault::MysqlExpr(trimmed.to_string());
        }
        return NormalizedDefault::Skip;
    }
    NormalizedDefault::Literal(raw_def.to_string())
}

pub fn format_doris_default_clause(
    col: &ColumnSchema,
    mapped_sql_type: &str,
    effective_nullable: bool,
) -> String {
    let parsed = parse_sql_type(mapped_sql_type);
    let non_default_type = matches!(
        parsed.base_type.as_str(),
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
    let mapped = MappedType {
        sql_type: mapped_sql_type.to_string(),
        doris_key_eligible: !non_default_type
            && !matches!(parsed.base_type.as_str(), "float" | "double"),
        doris_default_eligible: !non_default_type,
    };
    format_doris_default(col, &mapped, effective_nullable, true, EngineType::Mysql)
}

pub(crate) fn format_doris_default(
    col: &ColumnSchema,
    mapped: &MappedType,
    effective_nullable: bool,
    sync_default: bool,
    source_engine: EngineType,
) -> String {
    if !sync_default || !mapped.doris_default_eligible {
        return String::new();
    }
    let Some(raw_def) = col.default_value.as_deref() else {
        return String::new();
    };
    match normalize_column_default(raw_def, col, source_engine) {
        NormalizedDefault::SqlNull => {
            if effective_nullable {
                " DEFAULT NULL".to_string()
            } else {
                String::new()
            }
        }
        NormalizedDefault::CurrentTimestamp { .. } => {
            // Doris requires matching precision: DATETIME(3) / DATETIMEV2(3) -> DEFAULT CURRENT_TIMESTAMP(3).
            let up = mapped.sql_type.trim().to_ascii_uppercase();
            if let Some(rest) = up
                .strip_prefix("DATETIMEV2")
                .or_else(|| up.strip_prefix("DATETIME"))
            {
                let trimmed_rest = rest.trim();
                if trimmed_rest.starts_with('(') && trimmed_rest.ends_with(')') {
                    return format!(" DEFAULT CURRENT_TIMESTAMP{}", trimmed_rest);
                }
                return " DEFAULT CURRENT_TIMESTAMP".to_string();
            }
            String::new()
        }
        NormalizedDefault::MysqlExpr(_) | NormalizedDefault::Skip => String::new(),
        NormalizedDefault::Literal(val) => {
            let up = mapped.sql_type.trim().to_ascii_uppercase();
            // MySQL zero-date fallback aligned with production ods_ddp tables
            if val.trim().starts_with("0000-00-00") {
                if up.starts_with("DATETIME") {
                    return " DEFAULT \"1970-01-01 00:00:00\"".to_string();
                }
                if up == "DATE" || up == "DATEV2" {
                    return " DEFAULT \"1970-01-01\"".to_string();
                }
            }
            // BIT literal like b'0' / b'1' / b'101'
            if up == "BOOLEAN" || up == "BOOL" {
                if val.trim() == "1"
                    || parse_mysql_bit_literal(&val).is_some_and(|v| v != 0)
                    || val.trim().eq_ignore_ascii_case("true")
                {
                    return " DEFAULT \"true\"".to_string();
                }
                return " DEFAULT \"false\"".to_string();
            }
            if let Some(bit_val) = parse_mysql_bit_literal(&val) {
                return format!(" DEFAULT \"{}\"", bit_val);
            }
            format!(" DEFAULT \"{}\"", escape_string_literal(&val))
        }
    }
}

fn format_mysql_default(
    col: &ColumnSchema,
    effective_nullable: bool,
    target_sql_type: &str,
    sync_default: bool,
    source_engine: EngineType,
) -> String {
    if !sync_default {
        return String::new();
    }
    let Some(raw_def) = col.default_value.as_deref() else {
        return String::new();
    };
    let target_parsed = parse_sql_type(target_sql_type);
    let target_base = target_parsed.base_type.as_str();
    match normalize_column_default(raw_def, col, source_engine) {
        NormalizedDefault::SqlNull => {
            if effective_nullable {
                " DEFAULT NULL".to_string()
            } else {
                String::new()
            }
        }
        NormalizedDefault::CurrentTimestamp { on_update } => {
            // MySQL requires CURRENT_TIMESTAMP(fsp) precision to match the column's DATETIME/TIMESTAMP(fsp).
            if !matches!(target_base, "datetime" | "timestamp") {
                return String::new();
            }
            let fsp = target_parsed.args.first().copied().unwrap_or(0).min(6);
            let ts_expr = if fsp > 0 {
                format!("CURRENT_TIMESTAMP({})", fsp)
            } else {
                "CURRENT_TIMESTAMP".to_string()
            };
            if on_update {
                format!(" DEFAULT {} ON UPDATE {}", ts_expr, ts_expr)
            } else {
                format!(" DEFAULT {}", ts_expr)
            }
        }
        NormalizedDefault::MysqlExpr(expr) => {
            // MySQL 8.0 requires parentheses around expression defaults (e.g. DEFAULT (uuid())).
            if expr.starts_with('(') && expr.ends_with(')') {
                format!(" DEFAULT {}", expr)
            } else {
                format!(" DEFAULT ({})", expr)
            }
        }
        NormalizedDefault::Skip => String::new(),
        NormalizedDefault::Literal(val) => {
            // MySQL forbids literal DEFAULT values on TEXT/BLOB/JSON columns
            if matches!(
                target_base,
                "tinytext"
                    | "text"
                    | "mediumtext"
                    | "longtext"
                    | "tinyblob"
                    | "blob"
                    | "mediumblob"
                    | "longblob"
                    | "json"
            ) {
                return String::new();
            }
            let trimmed = val.trim();
            // MySQL 8.0 strict mode (`NO_ZERO_DATE`) rejects `DEFAULT '0000-00-00'` / `'0000-00-00 00:00:00'`
            if trimmed.starts_with("0000-00-00") {
                if matches!(target_base, "datetime" | "timestamp") {
                    return " DEFAULT '1970-01-01 00:00:00'".to_string();
                }
                if target_base == "date" {
                    return " DEFAULT '1970-01-01'".to_string();
                }
            }
            if parse_mysql_bit_literal(trimmed).is_some() {
                return format!(" DEFAULT {}", trimmed);
            }
            if matches!(
                target_base,
                "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "bit"
            ) {
                if trimmed.eq_ignore_ascii_case("true") {
                    return " DEFAULT '1'".to_string();
                }
                if trimmed.eq_ignore_ascii_case("false") {
                    return " DEFAULT '0'".to_string();
                }
            }
            let escaped = val.replace('\\', "\\\\").replace('\'', "''");
            format!(" DEFAULT '{}'", escaped)
        }
    }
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
        EngineType::Rustsql => {
            build_rustsql_create_table(src_schema, &active_cols, &effective_pks, opts)
        }
        other => build_schemaless_metadata(&active_cols, &effective_pks, opts, other),
    }
}

/// Returns `(synthetic ColumnSchema, exact Doris target SQL type)` for enabled metadata PKs.
/// Keeping the exact Doris target type prevents 4x UTF8MB4 inflation when `source_engine` is MySQL/PG.
fn build_doris_meta_pk_column(
    name: &str,
    opts: &CreateTableOptions,
) -> Option<(ColumnSchema, &'static str)> {
    if !opts.system_metadata.enabled {
        return None;
    }
    let matches_meta = |enabled: bool, raw_name: &str| -> bool {
        enabled && name.eq_ignore_ascii_case(raw_name)
    };
    let doris_type = if matches_meta(opts.system_metadata.include_source_db, "__src_db__")
        || matches_meta(opts.system_metadata.include_source_table, "__src_table__")
    {
        "VARCHAR(256)"
    } else if matches_meta(opts.system_metadata.include_source_ds_id, "__src_ds_id__") {
        "BIGINT"
    } else if matches_meta(opts.system_metadata.include_op_type, "__op_type__") {
        "VARCHAR(16)"
    } else {
        return None;
    };
    let mut col = ColumnSchema::from_raw_type(name.to_string(), doris_type);
    col.nullable = false;
    col.is_primary_key = true;
    Some((col, doris_type))
}

fn coerce_doris_key_type(mapped: MappedType, is_key: bool) -> MappedType {
    if !is_key || mapped.doris_key_eligible {
        return mapped;
    }
    let base = parse_sql_type(&mapped.sql_type).base_type;
    let sql_type = if matches!(base.as_str(), "float" | "double" | "double precision") {
        "VARCHAR(64)".to_string()
    } else {
        format!("VARCHAR({})", crate::mapper::DORIS_VARCHAR_MAX_BYTES)
    };
    MappedType {
        sql_type,
        doris_key_eligible: true,
        doris_default_eligible: true,
    }
}

const FORBIDDEN_TOP_LEVEL_TYPE_KEYWORDS: &[&str] = &[
    "DROP",
    "DELETE",
    "INSERT",
    "UPDATE",
    "ALTER",
    "CREATE",
    "TRUNCATE",
    "EXEC",
    "EXECUTE",
    "UNION",
    "SELECT",
    "GRANT",
    "REVOKE",
    "DEFAULT",
    "PRIMARY",
    "FOREIGN",
    "REFERENCES",
    "CHECK",
    "GENERATED",
    "COMMENT",
    "ENGINE",
    "CONSTRAINT",
    "UNIQUE",
    "INDEX",
    "KEY",
    "COLLATE",
    "CHARSET",
    "AS",
    "ON",
    "WHERE",
    "FROM",
    "INTO",
    "VALUES",
];

/// Validates a user-supplied SQL column type override (e.g. `VARCHAR(255)`, `DECIMAL(18, 4) UNSIGNED`,
/// `TIMESTAMP(6) WITH TIME ZONE`, `Nullable(DateTime64(3, 'UTC'))`, `ARRAY<MAP<STRING, BIGINT>>`,
/// `ENUM('init', 'paid')`, `INTEGER[]`).
/// Rejects statement terminators, SQL comments, unbalanced delimiters, top-level commas,
/// and DDL/DML injection keywords.
pub fn validate_sql_type_override(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("SQL 列类型覆写不能为空".to_string());
    }
    if trimmed.len() > 256 {
        return Err("SQL 列类型覆写长度超过 256 字节上限".to_string());
    }
    if trimmed
        .bytes()
        .any(|b| b < 0x20 || b == 0x7f)
    {
        return Err("SQL 列类型覆写包含非法控制字符".to_string());
    }
    if !trimmed
        .as_bytes()
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic())
    {
        return Err(format!("SQL 列类型 '{}' 必须以字母开头", trimmed));
    }

    let bytes = trimmed.as_bytes();
    let mut i = 0usize;
    let mut paren_depth: i32 = 0;
    let mut angle_depth: i32 = 0;
    let mut bracket_depth: i32 = 0;
    let mut in_single = false;
    let mut top_level_tokens = String::new();

    while i < bytes.len() {
        let b = bytes[i];
        // Reject backslashes unconditionally (including inside single-quoted literals) so
        // dialects treating `\'` as an escape (MySQL/Doris/ClickHouse/Snowflake) cannot desync
        // quote boundaries via payloads like `ENUM('a\''); DROP DATABASE prod; -- ')`.
        if b == b'\\' {
            return Err(format!("SQL 列类型 '{}' 包含非法字符 '\\'", trimmed));
        }
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }

        // Disallow comments, statement terminators, double quotes, backticks
        if b == b';' || b == b'#' || b == b'"' || b == b'`' {
            return Err(format!(
                "SQL 列类型 '{}' 包含非法字符 '{}'",
                trimmed, b as char
            ));
        }
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            return Err(format!("SQL 列类型 '{}' 禁止包含 SQL 注释 '--'", trimmed));
        }
        if b == b'/' && i + 1 < bytes.len() && (bytes[i + 1] == b'*' || bytes[i + 1] == b'/') {
            return Err(format!("SQL 列类型 '{}' 禁止包含 SQL 注释", trimmed));
        }
        if b == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            return Err(format!("SQL 列类型 '{}' 禁止包含 SQL 注释 '*/'", trimmed));
        }

        let in_nested = paren_depth > 0 || angle_depth > 0;
        match b {
            b'\'' => {
                if !in_nested {
                    return Err(format!(
                        "SQL 列类型 '{}' 顶层不允许出现字符串字面量",
                        trimmed
                    ));
                }
                in_single = true;
            }
            b'(' => paren_depth += 1,
            b')' => {
                paren_depth -= 1;
                if paren_depth < 0 {
                    return Err(format!("SQL 列类型 '{}' 括号不匹配", trimmed));
                }
            }
            b'<' => angle_depth += 1,
            b'>' => {
                angle_depth -= 1;
                if angle_depth < 0 {
                    return Err(format!("SQL 列类型 '{}' 尖括号不匹配", trimmed));
                }
            }
            b'[' => bracket_depth += 1,
            b']' => {
                bracket_depth -= 1;
                if bracket_depth < 0 {
                    return Err(format!("SQL 列类型 '{}' 方括号不匹配", trimmed));
                }
            }
            b',' | b'*' | b':' | b'=' | b'-' | b'+' => {
                if !in_nested {
                    return Err(format!(
                        "SQL 列类型 '{}' 顶层不允许出现字符 '{}'",
                        trimmed, b as char
                    ));
                }
            }
            _ if b.is_ascii_alphanumeric() || b == b'_' || b == b' ' => {
                if !in_nested && bracket_depth == 0 {
                    top_level_tokens.push(b as char);
                }
            }
            _ => {
                return Err(format!(
                    "SQL 列类型 '{}' 包含不受支持的字符 '{}'",
                    trimmed, b as char
                ));
            }
        }
        if (b == b'(' || b == b'<' || b == b'[') && paren_depth + angle_depth + bracket_depth == 1 {
            top_level_tokens.push(' ');
        }
        i += 1;
    }

    if in_single || paren_depth != 0 || angle_depth != 0 || bracket_depth != 0 {
        return Err(format!("SQL 列类型 '{}' 存在未闭合的引号或括号", trimmed));
    }

    let mut prev_up: Option<String> = None;
    for word in top_level_tokens.split_whitespace() {
        let up = word.to_ascii_uppercase();
        if FORBIDDEN_TOP_LEVEL_TYPE_KEYWORDS.contains(&up.as_str())
            || (prev_up.as_deref() == Some("CHARACTER") && up == "SET")
        {
            return Err(format!(
                "SQL 列类型 '{}' 顶层不允许包含保留/注入关键字 '{}'",
                trimmed, word
            ));
        }
        prev_up = Some(up);
    }

    Ok(trimmed.to_string())
}

/// Validates all `column_type_overrides` in [`CreateTableOptions`] before generating or executing
/// DDL so invalid/injected type expressions fail fast instead of reaching SQL execution.
pub fn validate_create_table_overrides(opts: &CreateTableOptions) -> anyhow::Result<()> {
    for (col, raw_ty) in &opts.column_type_overrides {
        validate_sql_type_override(raw_ty)
            .map_err(|e| anyhow::anyhow!("列 `{}` 的类型覆写非法: {}", col, e))?;
    }
    Ok(())
}

fn resolve_valid_type_override(opts: &CreateTableOptions, col_name: &str) -> Option<String> {
    opts.column_type_overrides
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(col_name))
        .and_then(|(_, v)| validate_sql_type_override(v).ok())
}

fn resolve_doris_mapped_type(
    col: &ColumnSchema,
    is_key: bool,
    opts: &CreateTableOptions,
    exact_meta_type: Option<&str>,
) -> MappedType {
    let mapped = if let Some(ov) = resolve_valid_type_override(opts, &col.name) {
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
        let is_float = matches!(
            ov_parsed.base_type.as_str(),
            "float" | "double" | "double precision"
        );
        MappedType {
            sql_type: ov,
            doris_key_eligible: !non_default_type && !is_float,
            doris_default_eligible: !non_default_type,
        }
    } else if let Some(meta_ty) = exact_meta_type {
        MappedType {
            sql_type: meta_ty.to_string(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        }
    } else {
        map_column_type(
            opts.source_engine,
            EngineType::Doris,
            col,
            is_key,
            opts.timestamp_precision_override,
        )
    };
    coerce_doris_key_type(mapped, is_key)
}

fn first_enabled_doris_meta_dup_key_column(
    opts: &CreateTableOptions,
    active_cols: &[&ColumnSchema],
) -> Option<(ColumnSchema, &'static str)> {
    if !opts.system_metadata.enabled {
        return None;
    }
    let proc_col = opts.system_metadata.processing_time_column.trim();
    let proc_name = if proc_col.is_empty() {
        "processing_time_wedata_di"
    } else {
        proc_col
    };
    let candidates: [(bool, &str, &'static str, &str); 6] = [
        (
            opts.system_metadata.include_processing_time,
            proc_name,
            "DATETIME(3)",
            "数据写入时间",
        ),
        (
            opts.system_metadata.include_event_time,
            "__event_time__",
            "DATETIME(3)",
            "源端事件时间",
        ),
        (
            opts.system_metadata.include_source_ds_id,
            "__src_ds_id__",
            "BIGINT",
            "来源数据源ID",
        ),
        (
            opts.system_metadata.include_op_type,
            "__op_type__",
            "VARCHAR(16)",
            "操作类型(I/U/D)",
        ),
        (
            opts.system_metadata.include_source_db,
            "__src_db__",
            "VARCHAR(256)",
            "来源库名",
        ),
        (
            opts.system_metadata.include_source_table,
            "__src_table__",
            "VARCHAR(256)",
            "来源表名",
        ),
    ];
    for (enabled, raw_name, raw_type, cmt) in candidates {
        if !enabled {
            continue;
        }
        let target_name = apply_case(raw_name, opts.case_strategy);
        if active_cols
            .iter()
            .any(|c| apply_case(&c.name, opts.case_strategy).eq_ignore_ascii_case(&target_name))
        {
            continue;
        }
        let mut col = ColumnSchema::from_raw_type(raw_name.to_string(), raw_type);
        col.nullable = true;
        col.comment = Some(cmt.to_string());
        return Some((col, raw_type));
    }
    None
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
    let mut pk_cols: Vec<(ColumnSchema, Option<&'static str>)> = Vec::new();
    let mut non_pk_cols: Vec<(ColumnSchema, Option<&'static str>)> = Vec::new();

    for pk_name in effective_pks {
        if let Some(c) = active_cols
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(pk_name))
        {
            if !pk_cols
                .iter()
                .any(|(p, _)| p.name.eq_ignore_ascii_case(&c.name))
            {
                pk_cols.push(((*c).clone(), None));
            }
        } else if let Some((meta_pk, meta_ty)) = build_doris_meta_pk_column(pk_name, opts) {
            if !pk_cols
                .iter()
                .any(|(p, _)| p.name.eq_ignore_ascii_case(&meta_pk.name))
            {
                pk_cols.push((meta_pk, Some(meta_ty)));
            }
        }
    }
    let has_pk = !pk_cols.is_empty();
    let mut promoted_string_fallback_key = false;

    if has_pk {
        for c in active_cols {
            if !pk_cols
                .iter()
                .any(|(p, _)| p.name.eq_ignore_ascii_case(&c.name))
            {
                non_pk_cols.push(((*c).clone(), None));
            }
        }
    } else {
        // Non-PK table (or custom PKs did not match active cols) -> DUPLICATE KEY.
        // Resolve `column_type_overrides` BEFORE selecting key-eligible prefix columns (up to 32)
        // so overridden STRING/FLOAT columns are never illegally placed into DUPLICATE KEY.
        for c in active_cols {
            let mapped = resolve_doris_mapped_type(c, false, opts, None);
            if mapped.doris_key_eligible && pk_cols.len() < 32 {
                pk_cols.push(((*c).clone(), None));
            } else {
                non_pk_cols.push(((*c).clone(), None));
            }
        }

        // Doris OLAP tables forbid the first column from being STRING/TEXT/FLOAT/DOUBLE/JSON/
        // ARRAY/MAP/STRUCT even under DISTRIBUTED BY RANDOM. When every source column maps to a
        // non-key type (common for keyless TEXT+DOUBLE tables), promote a valid leading
        // DUPLICATE KEY column using a 3-tier fallback that minimizes semantic loss:
        //   1. First non-overridden STRING/TEXT source column -> VARCHAR(65533)
        //   2. First enabled key-eligible system metadata column (keeps DOUBLE/JSON/ARRAY native)
        //   3. First non-overridden source column whose `is_key=true` mapping is key-eligible
        if pk_cols.is_empty() && !non_pk_cols.is_empty() {
            if let Some(pos) = non_pk_cols.iter().position(|(c, _)| {
                resolve_valid_type_override(opts, &c.name).is_none()
                    && matches!(
                        parse_sql_type(&resolve_doris_mapped_type(c, false, opts, None).sql_type)
                            .base_type
                            .as_str(),
                        "string" | "text"
                    )
            }) {
                pk_cols.push(non_pk_cols.remove(pos));
                promoted_string_fallback_key = true;
            } else if let Some((meta_col, meta_ty)) =
                first_enabled_doris_meta_dup_key_column(opts, active_cols)
            {
                pk_cols.push((meta_col, Some(meta_ty)));
            } else if let Some(pos) = non_pk_cols.iter().position(|(c, _)| {
                resolve_valid_type_override(opts, &c.name).is_none()
                    && resolve_doris_mapped_type(c, true, opts, None).doris_key_eligible
            }) {
                pk_cols.push(non_pk_cols.remove(pos));
            }
        }
    }

    let ordered_src: Vec<&(ColumnSchema, Option<&'static str>)> =
        pk_cols.iter().chain(non_pk_cols.iter()).collect();
    let mut col_defs: Vec<String> = Vec::with_capacity(ordered_src.len() + 5);
    let mut ordered_col_names: Vec<String> = Vec::new();
    let mut key_col_names: Vec<String> = Vec::new();

    for (idx, (col, exact_meta_type)) in ordered_src.iter().enumerate() {
        let is_key = idx < pk_cols.len();
        let mapped = if is_key && promoted_string_fallback_key {
            MappedType {
                sql_type: "VARCHAR(65533)".to_string(),
                doris_key_eligible: true,
                doris_default_eligible: true,
            }
        } else {
            resolve_doris_mapped_type(col, is_key, opts, *exact_meta_type)
        };

        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        if is_key {
            key_col_names.push(target_col_name.clone());
        }

        // Primary key columns in UNIQUE KEY must be NOT NULL; non-PK DUPLICATE key columns preserve nullability
        let effective_nullable = !(has_pk && is_key) && col.nullable;
        let null_str = if effective_nullable { "NULL" } else { "NOT NULL" };
        let default_str = format_doris_default(
            col,
            &mapped,
            effective_nullable,
            opts.sync_default_value,
            opts.source_engine,
        );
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "DUPLICATE".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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
            let ov = resolve_valid_type_override(opts, &col.name);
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
        varchar_candidates.sort_by_key(|a| std::cmp::Reverse(a.1));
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
            opts.source_engine,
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "MYSQL".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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

fn format_rustsql_default(
    col: &ColumnSchema,
    effective_nullable: bool,
    sync_default_value: bool,
    source_engine: EngineType,
) -> String {
    if !sync_default_value || col.is_generated {
        return String::new();
    }
    let Some(raw) = col.default_value.as_deref() else {
        return String::new();
    };
    let trimmed = raw.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "CURRENT_DATE" || upper == "CURRENT_DATE()" {
        return " DEFAULT CURRENT_DATE".to_string();
    }
    if upper == "CURRENT_TIME" || upper == "CURRENT_TIME()" {
        return " DEFAULT CURRENT_TIME".to_string();
    }
    let col_dt = col.data_type.trim().to_ascii_lowercase();
    let is_bool_col = matches!(col_dt.as_str(), "bool" | "boolean");
    let is_string_col = matches!(
        col_dt.as_str(),
        "char"
            | "character"
            | "nchar"
            | "native character"
            | "varchar"
            | "nvarchar"
            | "varying character"
            | "character varying"
            | "text"
            | "tinytext"
            | "mediumtext"
            | "longtext"
            | "clob"
            | "string"
            | "enum"
            | "set"
    );

    match normalize_column_default(raw, col, source_engine) {
        NormalizedDefault::SqlNull => {
            if effective_nullable {
                " DEFAULT NULL".to_string()
            } else {
                String::new()
            }
        }
        NormalizedDefault::CurrentTimestamp { .. } => " DEFAULT CURRENT_TIMESTAMP".to_string(),
        NormalizedDefault::MysqlExpr(_) | NormalizedDefault::Skip => String::new(),
        NormalizedDefault::Literal(val) => {
            // Preserve explicit empty string or whitespace defaults even on nullable columns
            if val.is_empty() || val.trim().is_empty() {
                return format!(" DEFAULT '{}'", val.replace('\'', "''"));
            }
            let val_trimmed = val.trim();
            if is_bool_col || !is_string_col {
                if val_trimmed.eq_ignore_ascii_case("TRUE") {
                    return " DEFAULT 1".to_string();
                }
                if val_trimmed.eq_ignore_ascii_case("FALSE") {
                    return " DEFAULT 0".to_string();
                }
                if let Some(bit_val) = parse_mysql_bit_literal(val_trimmed) {
                    return format!(" DEFAULT {}", bit_val);
                }
                if is_plain_number_literal(val_trimmed) {
                    return format!(" DEFAULT {}", val_trimmed);
                }
            }
            format!(" DEFAULT '{}'", val.replace('\'', "''"))
        }
    }
}

fn build_rustsql_create_table(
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
        let sql_type = resolve_valid_type_override(opts, &col.name).unwrap_or_else(|| {
            map_column_type(
                opts.source_engine,
                EngineType::Rustsql,
                col,
                is_pk,
                opts.timestamp_precision_override,
            )
            .sql_type
        });
        let target_col_name = apply_case(&col.name, opts.case_strategy);
        ordered_col_names.push(target_col_name.clone());
        let effective_nullable = !is_pk && col.nullable;
        let null_str = if effective_nullable { "NULL" } else { "NOT NULL" };
        let default_str = format_rustsql_default(
            col,
            effective_nullable,
            opts.sync_default_value,
            opts.source_engine,
        );
        col_defs.push(format!(
            "  {} {} {}{}",
            escape_pg_ident(&target_col_name),
            sql_type,
            null_str,
            default_str
        ));
    }

    if opts.system_metadata.enabled {
        let mut push_meta_col = |raw_name: &str, sqlite_type: &str| {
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
                    sqlite_type,
                    if is_pk_meta { "NOT NULL" } else { "NULL" }
                ));
            }
        };
        if opts.system_metadata.include_processing_time {
            push_meta_col(&opts.system_metadata.processing_time_column, "DATETIME");
        }
        if opts.system_metadata.include_op_type {
            push_meta_col("__op_type__", "TEXT");
        }
        if opts.system_metadata.include_event_time {
            push_meta_col("__event_time__", "DATETIME");
        }
        if opts.system_metadata.include_source_db {
            push_meta_col("__src_db__", "TEXT");
        }
        if opts.system_metadata.include_source_table {
            push_meta_col("__src_table__", "TEXT");
        }
        if opts.system_metadata.include_source_ds_id {
            push_meta_col("__src_ds_id__", "INTEGER");
        }
    }

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "RUSTSQL".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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

    // Native RustSQL executes inside the selected database without `<db>.<table>` qualification.
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {} (\n{}\n);",
        escape_pg_ident(&opts.target_table),
        col_defs.join(",\n")
    );
    BuiltCreateTable {
        ddl,
        target_model: "RUSTSQL".to_string(),
        ordered_columns: ordered_col_names,
        key_columns: key_col_names,
    }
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
        let sql_type = resolve_valid_type_override(opts, &col.name).unwrap_or_else(|| {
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "POSTGRES".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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

fn unwrap_clickhouse_nullable(ty: &str) -> String {
    let mut s = ty.trim().to_string();
    loop {
        let lower = s.to_ascii_lowercase();
        if lower.starts_with("nullable(") && s.ends_with(')') {
            if let Some(inner) = s.get(9..s.len() - 1) {
                s = inner.trim().to_string();
                continue;
            }
        }
        if lower.starts_with("lowcardinality(") && s.ends_with(')') {
            if let Some(inner) = s.get(15..s.len() - 1) {
                let inner_unwrapped = unwrap_clickhouse_nullable(inner);
                if inner_unwrapped != inner.trim() {
                    s = format!("LowCardinality({})", inner_unwrapped);
                    continue;
                }
            }
        }
        break;
    }
    s
}

/// Formats a ClickHouse column type, unwrapping `Nullable(...)` for sorting/PK or non-null columns
/// and avoiding invalid `Nullable(...)` wrappers around composite/JSON/LowCardinality types.
pub(crate) fn format_clickhouse_column_type(base_type: &str, nullable: bool, is_pk: bool) -> String {
    let trimmed = base_type.trim();
    if is_pk || !nullable {
        return unwrap_clickhouse_nullable(trimmed);
    }
    let lower = trimmed.to_ascii_lowercase();
    let cannot_wrap = lower.starts_with("nullable(")
        || lower.starts_with("array(")
        || lower.starts_with("map(")
        || lower.starts_with("tuple(")
        || lower.starts_with("nested(")
        || lower.starts_with("lowcardinality(")
        || lower == "json"
        || lower.starts_with("json(");
    if cannot_wrap {
        trimmed.to_string()
    } else {
        format!("Nullable({})", trimmed)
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
        let base_type = resolve_valid_type_override(opts, &col.name).unwrap_or_else(|| {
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
        let ch_type = format_clickhouse_column_type(&base_type, col.nullable, is_pk);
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "CLICKHOUSE_MERGETREE".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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
        let sql_type = resolve_valid_type_override(opts, &col.name).unwrap_or_else(|| {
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "SNOWFLAKE".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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
        let sql_type = resolve_valid_type_override(opts, &col.name).unwrap_or_else(|| {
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

    if col_defs.is_empty() {
        return BuiltCreateTable {
            ddl: String::new(),
            target_model: "SQLSERVER".to_string(),
            ordered_columns: ordered_col_names,
            key_columns: key_col_names,
        };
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
                    is_doris_key: false,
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
                    is_doris_key: false,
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
        // Synthetic metadata PK columns must stay VARCHAR(256), never 4x inflated to VARCHAR(1024)
        assert!(
            built.ddl.contains("`__src_db__` VARCHAR(256) NOT NULL"),
            "ddl={}",
            built.ddl
        );
        assert!(
            built.ddl.contains("`__src_table__` VARCHAR(256) NOT NULL"),
            "ddl={}",
            built.ddl
        );
        assert!(!built.ddl.contains("VARCHAR(1024)"), "ddl={}", built.ddl);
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

    #[test]
    fn defaults_normalize_null_pg_and_mssql_expressions_without_invalid_sql() {
        // 1. Uppercase `data_type` + `NULL` default must never emit literal DEFAULT "NULL" / 'NULL'
        let mut vc_null = ColumnSchema::from_raw_type("note", "VARCHAR(64)");
        vc_null.data_type = "VARCHAR".into();
        vc_null.nullable = true;
        vc_null.default_value = Some("NULL".into());
        let mut vc_notnull = ColumnSchema::from_raw_type("code", "VARCHAR(32)");
        vc_notnull.data_type = "VARCHAR".into();
        vc_notnull.nullable = false;
        vc_notnull.default_value = Some("NULL".into());

        let s_mysql = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![vc_null, vc_notnull],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let d_out = build_create_table_ddl(
            &s_mysql,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "t".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(d_out.ddl.contains("`note` VARCHAR(256) NULL DEFAULT NULL"), "ddl={}", d_out.ddl);
        assert!(!d_out.ddl.contains("DEFAULT \"NULL\""), "ddl={}", d_out.ddl);
        assert!(!d_out.ddl.contains("NOT NULL DEFAULT"), "ddl={}", d_out.ddl);

        let m_out = build_create_table_ddl(
            &s_mysql,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "t".into(),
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
        assert!(m_out.ddl.contains("`note` VARCHAR(64) NULL DEFAULT NULL"), "ddl={}", m_out.ddl);
        assert!(!m_out.ddl.contains("DEFAULT 'NULL'"), "ddl={}", m_out.ddl);

        // 2. PostgreSQL defaults: nextval skipped, 'val'::type extracted, NULL::type normalized, now() -> CURRENT_TIMESTAMP
        let mut pg_id = ColumnSchema::from_raw_type("id", "integer");
        pg_id.nullable = false;
        pg_id.default_value = Some("nextval('orders_id_seq'::regclass)".into());
        let mut pg_status = ColumnSchema::from_raw_type("status", "character varying(32)");
        pg_status.nullable = false;
        pg_status.default_value = Some("'pending'::character varying".into());
        let mut pg_ts = ColumnSchema::from_raw_type("created_at", "timestamp(3) without time zone");
        pg_ts.nullable = false;
        pg_ts.default_value = Some("now()".into());
        let mut pg_flag = ColumnSchema::from_raw_type("active", "boolean");
        pg_flag.nullable = false;
        pg_flag.default_value = Some("true".into());
        let pg_schema = TableSchema {
            database: "public".into(),
            table: "orders".into(),
            columns: vec![pg_id, pg_status, pg_ts, pg_flag],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let pg_to_doris = build_create_table_ddl(
            &pg_schema,
            &CreateTableOptions {
                source_engine: EngineType::Postgres,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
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
        assert!(!pg_to_doris.ddl.contains("nextval"), "ddl={}", pg_to_doris.ddl);
        assert!(pg_to_doris.ddl.contains("`status` VARCHAR(128) NOT NULL DEFAULT \"pending\""), "ddl={}", pg_to_doris.ddl);
        assert!(pg_to_doris.ddl.contains("`created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)"), "ddl={}", pg_to_doris.ddl);
        assert!(pg_to_doris.ddl.contains("`active` BOOLEAN NOT NULL DEFAULT \"true\""), "ddl={}", pg_to_doris.ddl);

        let pg_to_mysql = build_create_table_ddl(
            &pg_schema,
            &CreateTableOptions {
                source_engine: EngineType::Postgres,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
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
        assert!(!pg_to_mysql.ddl.contains("nextval"), "ddl={}", pg_to_mysql.ddl);
        assert!(pg_to_mysql.ddl.contains("`status` VARCHAR(32) NOT NULL DEFAULT 'pending'"), "ddl={}", pg_to_mysql.ddl);
        assert!(pg_to_mysql.ddl.contains("`created_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)"), "ddl={}", pg_to_mysql.ddl);
        assert!(pg_to_mysql.ddl.contains("`active` TINYINT(1) NOT NULL DEFAULT '1'"), "ddl={}", pg_to_mysql.ddl);

        // 3. SQL Server defaults: ((0)) unwrapped, (getdate()) -> CURRENT_TIMESTAMP, (newid()) skipped, (N'hi') unwrapped
        let mut ms_cnt = ColumnSchema::from_raw_type("cnt", "int");
        ms_cnt.nullable = false;
        ms_cnt.default_value = Some("((0))".into());
        let mut ms_ts = ColumnSchema::from_raw_type("ts", "datetime2(3)");
        ms_ts.nullable = false;
        ms_ts.default_value = Some("(getdate())".into());
        let mut ms_uid = ColumnSchema::from_raw_type("uid", "uniqueidentifier");
        ms_uid.nullable = false;
        ms_uid.default_value = Some("(newid())".into());
        let mut ms_lbl = ColumnSchema::from_raw_type("lbl", "nvarchar(32)");
        ms_lbl.nullable = false;
        ms_lbl.default_value = Some("(N'init')".into());
        let ms_schema = TableSchema {
            database: "dbo".into(),
            table: "items".into(),
            columns: vec![ms_cnt, ms_ts, ms_uid, ms_lbl],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let ms_to_mysql = build_create_table_ddl(
            &ms_schema,
            &CreateTableOptions {
                source_engine: EngineType::Sqlserver,
                target_engine: EngineType::Mysql,
                target_db: "tgt".into(),
                target_table: "items".into(),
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
        assert!(ms_to_mysql.ddl.contains("`cnt` INT NOT NULL DEFAULT '0'"), "ddl={}", ms_to_mysql.ddl);
        assert!(ms_to_mysql.ddl.contains("`ts` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)"), "ddl={}", ms_to_mysql.ddl);
        assert!(!ms_to_mysql.ddl.contains("newid"), "ddl={}", ms_to_mysql.ddl);
        assert!(ms_to_mysql.ddl.contains("`lbl` VARCHAR(32) NOT NULL DEFAULT 'init'"), "ddl={}", ms_to_mysql.ddl);
    }

    #[test]
    fn clickhouse_nullable_handling_doris_unique_key_override_coercion_and_empty_col_defs_guard() {
        // 1. ClickHouse unwraps Nullable(...) on PK and avoids case-insensitively wrapping composite/JSON/LowCardinality types
        let mut pk = ColumnSchema::from_raw_type("id", "bigint");
        pk.nullable = true;
        let mut c_arr = ColumnSchema::from_raw_type("arr", "text");
        c_arr.nullable = true;
        let mut c_map = ColumnSchema::from_raw_type("mp", "text");
        c_map.nullable = true;
        let mut c_tup = ColumnSchema::from_raw_type("tp", "text");
        c_tup.nullable = true;
        let mut c_nest = ColumnSchema::from_raw_type("ns", "text");
        c_nest.nullable = true;
        let mut c_lc = ColumnSchema::from_raw_type("lc", "text");
        c_lc.nullable = true;
        let mut c_json = ColumnSchema::from_raw_type("js", "json");
        c_json.nullable = true;
        let mut c_null = ColumnSchema::from_raw_type("nu", "int");
        c_null.nullable = true;

        let mut ch_ov = BTreeMap::new();
        ch_ov.insert("id".into(), "nullable(Int64)".into());
        ch_ov.insert("arr".into(), "array(String)".into());
        ch_ov.insert("mp".into(), "map(String, Int32)".into());
        ch_ov.insert("tp".into(), "tuple(Int32, String)".into());
        ch_ov.insert("ns".into(), "nested(k String)".into());
        ch_ov.insert("lc".into(), "lowcardinality(String)".into());
        ch_ov.insert("js".into(), "JSON".into());
        ch_ov.insert("nu".into(), "nullable(Int32)".into());

        let ch_schema = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![pk, c_arr, c_map, c_tup, c_nest, c_lc, c_json, c_null],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let ch_built = build_create_table_ddl(
            &ch_schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Clickhouse,
                target_db: "dwd".into(),
                target_table: "t".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: ch_ov,
                excluded_columns: vec![],
            },
        );
        assert!(ch_built.ddl.contains("`id` Int64\n") || ch_built.ddl.contains("`id` Int64,"), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(array("), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(map("), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(tuple("), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(nested("), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(lowcardinality("), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(JSON)"), "ddl={}", ch_built.ddl);
        assert!(!ch_built.ddl.contains("Nullable(nullable("), "ddl={}", ch_built.ddl);

        // 2. Doris UNIQUE KEY PK columns with ineligible overrides (STRING / FLOAT / DOUBLE) are coerced safely
        let mut doris_ov = BTreeMap::new();
        doris_ov.insert("k_str".into(), "STRING".into());
        doris_ov.insert("k_flt".into(), "DOUBLE".into());
        let doris_pk_schema = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![
                ColumnSchema::from_raw_type("k_str", "varchar(32)"),
                ColumnSchema::from_raw_type("k_flt", "double"),
            ],
            primary_keys: vec!["k_str".into(), "k_flt".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let d_built = build_create_table_ddl(
            &doris_pk_schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "t".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: false,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: doris_ov,
                excluded_columns: vec![],
            },
        );
        assert!(d_built.ddl.contains("`k_str` VARCHAR(65533) NOT NULL"), "ddl={}", d_built.ddl);
        assert!(d_built.ddl.contains("`k_flt` VARCHAR(64) NOT NULL"), "ddl={}", d_built.ddl);
        assert!(d_built.ddl.contains("UNIQUE KEY(`k_str`, `k_flt`)"), "ddl={}", d_built.ddl);

        // 3. Empty col_defs (all columns excluded, no metadata cols) must never emit invalid `CREATE TABLE ... ()`
        let one_col = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![ColumnSchema::from_raw_type("only_col", "int")],
            primary_keys: vec!["only_col".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        for target_engine in [
            EngineType::Doris,
            EngineType::Mysql,
            EngineType::Oceanbase,
            EngineType::Postgres,
            EngineType::Kingbase,
            EngineType::Clickhouse,
            EngineType::Snowflake,
            EngineType::Sqlserver,
            EngineType::Rustsql,
        ] {
            let built = build_create_table_ddl(
                &one_col,
                &CreateTableOptions {
                    source_engine: EngineType::Mysql,
                    target_engine,
                    target_db: "tgt".into(),
                    target_table: "t".into(),
                    case_strategy: CaseStrategy::KeepSource,
                    system_metadata: SystemMetadataConfig::default(),
                    doris_buckets: "10".into(),
                    doris_replication_num: None,
                    sync_default_value: false,
                    timestamp_precision_override: None,
                    custom_primary_keys: vec![],
                    column_type_overrides: BTreeMap::new(),
                    excluded_columns: vec!["only_col".into()],
                },
            );
            assert!(
                built.ddl.is_empty(),
                "engine={:?} should not emit invalid empty CREATE TABLE: {}",
                target_engine,
                built.ddl
            );
        }
    }

    #[test]
    fn high_sec1f_column_type_overrides_blocks_sql_injection_across_all_builders() {
        let schema = TableSchema {
            database: "d".into(),
            table: "t".into(),
            columns: vec![ColumnSchema::from_raw_type("id", "bigint")],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let mut ov = BTreeMap::new();
        ov.insert("id".into(), "INT); DROP DATABASE prod; --".into());

        for target_engine in [
            EngineType::Doris,
            EngineType::Mysql,
            EngineType::Postgres,
            EngineType::Clickhouse,
            EngineType::Snowflake,
            EngineType::Sqlserver,
            EngineType::Rustsql,
        ] {
            let built = build_create_table_ddl(
                &schema,
                &CreateTableOptions {
                    source_engine: EngineType::Mysql,
                    target_engine,
                    target_db: "tgt".into(),
                    target_table: "t".into(),
                    case_strategy: CaseStrategy::KeepSource,
                    system_metadata: SystemMetadataConfig::default(),
                    doris_buckets: "10".into(),
                    doris_replication_num: None,
                    sync_default_value: false,
                    timestamp_precision_override: None,
                    custom_primary_keys: vec![],
                    column_type_overrides: ov.clone(),
                    excluded_columns: vec![],
                },
            );
            assert!(
                !built.ddl.contains("DROP DATABASE"),
                "engine={:?} spliced malicious column_type_override into DDL: {}",
                target_engine,
                built.ddl
            );
        }

        // Valid SQL types across all supported dialects MUST be accepted
        for valid in [
            "BIGINT UNSIGNED",
            "VARCHAR(255)",
            "DECIMAL(18, 4)",
            "DECIMALV3(20, 6)",
            "DATETIMEV2(6)",
            "DOUBLE PRECISION",
            "TIMESTAMP(6) WITH TIME ZONE",
            "TIMESTAMP WITHOUT TIME ZONE",
            "TIMESTAMP_NTZ(6)",
            "NVARCHAR(MAX)",
            "VARCHAR(*)",
            "INTEGER[]",
            "ARRAY<MAP<STRING, VARCHAR(64)>>",
            "STRUCT<a:INT, b:STRING>",
            "Nullable(DateTime64(3, 'UTC'))",
            "LowCardinality(Nullable(String))",
            "Enum8('a' = -1, 'b' = 2)",
            "ENUM('init', 'paid')",
        ] {
            assert!(
                validate_sql_type_override(valid).is_ok(),
                "expected valid SQL type '{}' to pass validation",
                valid
            );
        }

        // Injection payloads MUST be rejected
        for malicious in [
            "",
            "INT); DROP DATABASE prod; --",
            "INT, evil INT",
            "INT DEFAULT (SELECT 1)",
            "INT /* comment */",
            "INT; SELECT 1",
            "INT # comment",
            "VARCHAR(10))",
            "VARCHAR(10",
            "ARRAY<STRING>>",
            "INT\nDROP TABLE x",
        ] {
            assert!(
                validate_sql_type_override(malicious).is_err(),
                "expected malicious SQL type '{}' to be rejected",
                malicious
            );
        }
    }

    #[test]
    fn doris_default_formatting_handles_datetimev2_datev2_and_lowercase_overrides() {
        let mut ts_col = ColumnSchema::from_raw_type("updated_at", "datetime(3)");
        ts_col.nullable = false;
        ts_col.default_value = Some("CURRENT_TIMESTAMP(3)".into());

        let mut dt_col = ColumnSchema::from_raw_type("biz_date", "date");
        dt_col.nullable = false;
        dt_col.default_value = Some("0000-00-00".into());

        let mut bool_col = ColumnSchema::from_raw_type("is_active", "bit(1)");
        bool_col.nullable = false;
        bool_col.default_value = Some("b'1'".into());

        let schema = TableSchema {
            database: "ec".into(),
            table: "t_defaults".into(),
            columns: vec![
                ColumnSchema::from_raw_type("id", "bigint"),
                ts_col,
                dt_col,
                bool_col,
            ],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let mut ov = BTreeMap::new();
        ov.insert("updated_at".into(), "datetimev2(3)".into());
        ov.insert("biz_date".into(), "datev2".into());
        ov.insert("is_active".into(), "boolean".into());

        let built = build_create_table_ddl(
            &schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods".into(),
                target_table: "t_defaults".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: ov,
                excluded_columns: vec![],
            },
        );
        assert!(
            built.ddl.contains("DEFAULT CURRENT_TIMESTAMP(3)"),
            "expected precision-matched CURRENT_TIMESTAMP(3) for datetimev2(3), got:\n{}",
            built.ddl
        );
        assert!(
            built.ddl.contains("DEFAULT \"1970-01-01\""),
            "expected zero-date rewrite for datev2, got:\n{}",
            built.ddl
        );
        assert!(
            built.ddl.contains("DEFAULT \"true\""),
            "expected boolean bit literal rewrite for lowercase boolean override, got:\n{}",
            built.ddl
        );
    }

    #[test]
    fn validate_sql_type_override_blocks_backslash_in_string_and_allows_character_varying() {
        // Backslash inside single-quoted ENUM must be rejected (prevents MySQL/Doris/CH/SF quote desync)
        assert!(validate_sql_type_override("ENUM('a\\''); DROP DATABASE prod; -- ')").is_err());
        assert!(validate_sql_type_override("VARCHAR(64) CHARACTER SET latin1").is_err());
        // Standard SQL CHARACTER / CHARACTER VARYING and MySQL SET(...) remain valid
        assert!(validate_sql_type_override("CHARACTER VARYING(255)").is_ok());
        assert!(validate_sql_type_override("CHARACTER(10)").is_ok());
        assert!(validate_sql_type_override("SET('a', 'b')").is_ok());
    }

    #[test]
    fn doris_keyless_all_non_key_columns_never_emits_illegal_string_or_double_first_column() {
        // 1. Keyless all-TEXT + DOUBLE table: promotes first STRING/TEXT column `order_id` to
        // VARCHAR(65533) as DUPLICATE KEY, keeping `amount` as DOUBLE and preserving metadata once.
        let mut c_order = ColumnSchema::from_raw_type("order_id", "TEXT");
        c_order.nullable = false;
        let mut c_uid = ColumnSchema::from_raw_type("uid", "TEXT");
        c_uid.nullable = false;
        let c_cust = ColumnSchema::from_raw_type("customer_id", "TEXT");
        let c_amt = ColumnSchema::from_raw_type("amount", "DOUBLE");
        let mut c_evt = ColumnSchema::from_raw_type("event_time", "TEXT");
        c_evt.nullable = false;
        let rejects = TableSchema {
            database: "default".into(),
            table: "call_mirror_rejects".into(),
            columns: vec![c_order, c_uid, c_cust, c_amt, c_evt],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let sys_enabled = SystemMetadataConfig {
            enabled: true,
            include_processing_time: true,
            processing_time_column: "processing_time_wedata_di".into(),
            ..Default::default()
        };
        let built = build_create_table_ddl(
            &rejects,
            &CreateTableOptions {
                source_engine: EngineType::Rustsql,
                target_engine: EngineType::Doris,
                target_db: "ods_analytics".into(),
                target_table: "call_mirror_rejects".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: sys_enabled.clone(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(built.target_model, "DUPLICATE");
        assert_eq!(built.key_columns, vec!["order_id"]);
        assert_eq!(built.ordered_columns[0], "order_id");
        assert!(
            built.ddl.contains("`order_id` VARCHAR(65533) NOT NULL"),
            "ddl={}",
            built.ddl
        );
        assert!(built.ddl.contains("`amount` DOUBLE NULL"), "ddl={}", built.ddl);
        assert!(
            built.ddl.contains("DUPLICATE KEY(`order_id`)"),
            "ddl={}",
            built.ddl
        );
        assert!(
            built.ddl.contains("DISTRIBUTED BY HASH(`order_id`) BUCKETS 10"),
            "ddl={}",
            built.ddl
        );
        assert_eq!(
            built.ddl.matches("`processing_time_wedata_di`").count(),
            1,
            "metadata column must not be duplicated: {}",
            built.ddl
        );

        // 2. Tier 2: DOUBLE-only keyless table with system_metadata enabled promotes
        // `processing_time_wedata_di DATETIME(3)` to first column so DOUBLE columns stay numeric.
        let floats_only = TableSchema {
            database: "default".into(),
            table: "metrics".into(),
            columns: vec![
                ColumnSchema::from_raw_type("amount", "DOUBLE"),
                ColumnSchema::from_raw_type("score", "DOUBLE"),
            ],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built_meta = build_create_table_ddl(
            &floats_only,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods_analytics".into(),
                target_table: "metrics".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: sys_enabled,
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(built_meta.key_columns, vec!["processing_time_wedata_di"]);
        assert_eq!(built_meta.ordered_columns[0], "processing_time_wedata_di");
        assert!(built_meta.ddl.contains("`amount` DOUBLE NULL"));
        assert!(built_meta.ddl.contains("`score` DOUBLE NULL"));
        assert!(built_meta.ddl.contains("DUPLICATE KEY(`processing_time_wedata_di`)"));
        assert_eq!(
            built_meta.ddl.matches("`processing_time_wedata_di`").count(),
            3
        );
        assert_eq!(built_meta.ddl.matches("DATETIME(3)").count(), 1);

        // 3. Tier 3: DOUBLE-only keyless table WITHOUT system metadata promotes first column via is_key=true
        let built_no_meta = build_create_table_ddl(
            &floats_only,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods_analytics".into(),
                target_table: "metrics".into(),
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
        assert_eq!(built_no_meta.key_columns, vec!["amount"]);
        assert!(built_no_meta.ddl.contains("`amount` VARCHAR(64) NULL"));
        assert!(built_no_meta.ddl.contains("`score` DOUBLE NULL"));
        assert!(built_no_meta.ddl.contains("DUPLICATE KEY(`amount`)"));

        // 4. Respects explicit column_type_overrides on column 0 by promoting column 1 instead
        let mut ov = BTreeMap::new();
        ov.insert("order_id".into(), "STRING".into());
        let built_ov = build_create_table_ddl(
            &rejects,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Doris,
                target_db: "ods_analytics".into(),
                target_table: "call_mirror_rejects".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: ov,
                excluded_columns: vec![],
            },
        );
        assert_eq!(built_ov.key_columns, vec!["uid"]);
        assert_eq!(built_ov.ordered_columns[0], "uid");
        assert!(built_ov.ddl.contains("`uid` VARCHAR(65533) NOT NULL"));
        assert!(built_ov.ddl.contains("`order_id` STRING NOT NULL"));
    }

    #[test]
    fn builds_rustsql_create_table_ddl_with_composite_pk_defaults_and_sys_meta() {
        let mut rs_c1 = ColumnSchema::from_raw_type("tenant_id", "bigint");
        rs_c1.nullable = false;
        let mut rs_c2 = ColumnSchema::from_raw_type("order_id", "bigint unsigned");
        rs_c2.nullable = false;
        let mut rs_c3 = ColumnSchema::from_raw_type("amount", "decimal(12, 2)");
        rs_c3.nullable = true;
        rs_c3.default_value = Some("0.00".into());
        let mut rs_c4 = ColumnSchema::from_raw_type("wide_dec", "decimal(30, 8)");
        rs_c4.nullable = true;
        let rs_schema = TableSchema {
            database: "shop".into(),
            table: "orders".into(),
            columns: vec![rs_c1, rs_c2, rs_c3, rs_c4],
            primary_keys: vec!["tenant_id".into(), "order_id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built_rs = build_create_table_ddl(
            &rs_schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Rustsql,
                target_db: "analytics".into(),
                target_table: "orders".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig {
                    enabled: true,
                    include_processing_time: true,
                    include_source_ds_id: true,
                    ..Default::default()
                },
                doris_buckets: "10".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert_eq!(built_rs.target_model, "RUSTSQL");
        assert!(
            built_rs.ddl.starts_with("CREATE TABLE IF NOT EXISTS \"orders\" ("),
            "ddl={}",
            built_rs.ddl
        );
        assert!(built_rs.ddl.contains("\"tenant_id\" INTEGER NOT NULL"), "ddl={}", built_rs.ddl);
        assert!(built_rs.ddl.contains("\"order_id\" TEXT NOT NULL"), "ddl={}", built_rs.ddl);
        assert!(
            built_rs.ddl.contains("\"amount\" DECIMAL(12,2) NULL DEFAULT 0.00"),
            "ddl={}",
            built_rs.ddl
        );
        assert!(built_rs.ddl.contains("\"wide_dec\" TEXT NULL"), "ddl={}", built_rs.ddl);
        assert!(
            built_rs.ddl.contains("\"__src_ds_id__\" INTEGER NOT NULL"),
            "ddl={}",
            built_rs.ddl
        );
        assert!(
            built_rs.ddl.contains("PRIMARY KEY (\"__src_ds_id__\", \"tenant_id\", \"order_id\")"),
            "ddl={}",
            built_rs.ddl
        );
    }

    #[test]
    fn rustsql_default_normalizes_nan_inf_on_update_pg_casts_mssql_parens_and_nullable_empty() {
        let mut c_nan = ColumnSchema::from_raw_type("nan_tag", "varchar(16)");
        c_nan.default_value = Some("NaN".into());
        let mut c_inf = ColumnSchema::from_raw_type("inf_tag", "varchar(16)");
        c_inf.default_value = Some("inf".into());
        let mut c_upd = ColumnSchema::from_raw_type("updated_at", "timestamp");
        c_upd.default_value = Some("CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)".into());
        let mut c_empty = ColumnSchema::from_raw_type("note", "varchar(32)");
        c_empty.nullable = true;
        c_empty.default_value = Some("".into());
        let mut c_space = ColumnSchema::from_raw_type("pad", "char(1)");
        c_space.nullable = true;
        c_space.default_value = Some(" ".into());

        let mysql_schema = TableSchema {
            database: "app".into(),
            table: "t".into(),
            columns: vec![c_nan, c_inf, c_upd, c_empty, c_space],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built_mysql = build_create_table_ddl(
            &mysql_schema,
            &CreateTableOptions {
                source_engine: EngineType::Mysql,
                target_engine: EngineType::Rustsql,
                target_db: "app".into(),
                target_table: "t".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(
            built_mysql
                .ddl
                .contains("\"nan_tag\" VARCHAR(16) NULL DEFAULT 'NaN'"),
            "NaN must be quoted string, not bare numeric NaN: {}",
            built_mysql.ddl
        );
        assert!(
            built_mysql
                .ddl
                .contains("\"inf_tag\" VARCHAR(16) NULL DEFAULT 'inf'"),
            "inf must be quoted string, not bare numeric inf: {}",
            built_mysql.ddl
        );
        assert!(
            built_mysql
                .ddl
                .contains("\"updated_at\" DATETIME NULL DEFAULT CURRENT_TIMESTAMP"),
            "CURRENT_TIMESTAMP ON UPDATE must map to DEFAULT CURRENT_TIMESTAMP: {}",
            built_mysql.ddl
        );
        assert!(
            built_mysql.ddl.contains("\"note\" VARCHAR(32) NULL DEFAULT ''"),
            "nullable empty string default must be preserved: {}",
            built_mysql.ddl
        );
        assert!(
            built_mysql.ddl.contains("\"pad\" VARCHAR(1) NULL DEFAULT ' '"),
            "single-space default must be preserved: {}",
            built_mysql.ddl
        );

        let mut pg_cast = ColumnSchema::from_raw_type("status", "varchar(32)");
        pg_cast.default_value = Some("'active'::character varying".into());
        let mut pg_seq = ColumnSchema::from_raw_type("seq_id", "bigint");
        pg_seq.default_value = Some("nextval('t_seq'::regclass)".into());
        let pg_schema = TableSchema {
            database: "public".into(),
            table: "t_pg".into(),
            columns: vec![pg_cast, pg_seq],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built_pg = build_create_table_ddl(
            &pg_schema,
            &CreateTableOptions {
                source_engine: EngineType::Postgres,
                target_engine: EngineType::Rustsql,
                target_db: "public".into(),
                target_table: "t_pg".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(
            built_pg
                .ddl
                .contains("\"status\" VARCHAR(32) NULL DEFAULT 'active'"),
            "PG cast default must be unwrapped cleanly: {}",
            built_pg.ddl
        );
        assert!(
            !built_pg.ddl.contains("nextval"),
            "PG nextval expression must be skipped for RustSQL: {}",
            built_pg.ddl
        );

        let mut mssql_num = ColumnSchema::from_raw_type("retries", "int");
        mssql_num.default_value = Some("((0))".into());
        let mssql_schema = TableSchema {
            database: "dbo".into(),
            table: "t_ms".into(),
            columns: vec![mssql_num],
            primary_keys: vec![],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        };
        let built_ms = build_create_table_ddl(
            &mssql_schema,
            &CreateTableOptions {
                source_engine: EngineType::Sqlserver,
                target_engine: EngineType::Rustsql,
                target_db: "dbo".into(),
                target_table: "t_ms".into(),
                case_strategy: CaseStrategy::KeepSource,
                system_metadata: SystemMetadataConfig::default(),
                doris_buckets: "AUTO".into(),
                doris_replication_num: None,
                sync_default_value: true,
                timestamp_precision_override: None,
                custom_primary_keys: vec![],
                column_type_overrides: BTreeMap::new(),
                excluded_columns: vec![],
            },
        );
        assert!(
            built_ms.ddl.contains("\"retries\" INTEGER NULL DEFAULT 0"),
            "SQL Server ((0)) default must be unwrapped cleanly: {}",
            built_ms.ddl
        );
    }
}
