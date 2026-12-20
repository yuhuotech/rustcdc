use super::lexer::strip_leading_sql_comments;
use crate::types::ColumnSchema;
use regex::Regex;
use sqlparser::ast::{
    ColumnOption, Expr, GeneratedExpressionMode, ObjectName, UnaryOperator, Value as SqlValue,
};
use std::sync::OnceLock;
use rustcdc_protocol::EngineType;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::enum_variant_names)]
pub(super) enum FallbackDdlHead {
    CreateTable { temporary: bool },
    DropTable { temporary: bool },
    TruncateTable,
    AlterTable,
}

/// Extracts `(head_kind, source_db, source_table)` from DDL statements when `sqlparser` fails
/// (e.g. production MySQL `CREATE TABLE ... PARTITION BY ... ROW_FORMAT=DYNAMIC`).
pub(super) fn extract_fallback_ddl_head(
    sql: &str,
    default_db: &str,
) -> Option<(FallbackDdlHead, String, String)> {
    static RE_FALLBACK_HEAD: OnceLock<Regex> = OnceLock::new();
    let re = RE_FALLBACK_HEAD.get_or_init(|| {
        Regex::new(
            r#"(?i)^(ALTER|DROP|TRUNCATE|CREATE)\s+(?:(TEMPORARY|/\*!\d+\s+TEMPORARY\s*\*/)\s+)?(?:TABLE\s+)?(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+)(?:\s*\.\s*(`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+))?"#,
        )
        .expect("valid fallback ddl head regex")
    });
    let stripped = strip_leading_sql_comments(sql);
    let caps = re.captures(stripped)?;
    let kw = caps.get(1)?.as_str().to_ascii_uppercase();
    // For CREATE/DROP/ALTER require explicit `TABLE` keyword so `CREATE DATABASE`/`CREATE INDEX` aren't misclassified.
    let head_prefix = &stripped[..caps.get(3)?.start()];
    let has_table_kw = head_prefix
        .to_ascii_uppercase()
        .split_whitespace()
        .any(|tok| tok == "TABLE");
    if kw != "TRUNCATE" && !has_table_kw {
        return None;
    }
    let temporary = caps.get(2).is_some();
    let head = match kw.as_str() {
        "CREATE" => FallbackDdlHead::CreateTable { temporary },
        "DROP" => FallbackDdlHead::DropTable { temporary },
        "TRUNCATE" => FallbackDdlHead::TruncateTable,
        "ALTER" => FallbackDdlHead::AlterTable,
        _ => return None,
    };
    let first = unquote_ident(caps.get(3)?.as_str());
    let (sdb, stbl) = if let Some(second) = caps.get(4) {
        (first, unquote_ident(second.as_str()))
    } else {
        (default_db.to_string(), first)
    };
    Some((head, sdb, stbl))
}

pub(super) fn extract_fallback_ddl_target(sql: &str, default_db: &str) -> Option<(String, String)> {
    extract_fallback_ddl_head(sql, default_db).map(|(_, db, tbl)| (db, tbl))
}

fn escape_mysql_single_quoted(val: &str) -> String {
    val.replace('\\', "\\\\")
        .replace('\'', "''")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

fn escape_doris_double_quoted(val: &str) -> String {
    val.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

pub(super) fn format_alter_comment(comment: Option<&str>, target_engine: EngineType) -> String {
    match comment.filter(|s| !s.is_empty()) {
        Some(c) => match target_engine {
            EngineType::Mysql | EngineType::Oceanbase => {
                format!(" COMMENT '{}'", escape_mysql_single_quoted(c))
            }
            EngineType::Doris => format!(" COMMENT \"{}\"", escape_doris_double_quoted(c)),
            _ => String::new(),
        },
        None => String::new(),
    }
}

pub(super) fn parse_mysql_bit_literal(raw: &str) -> Option<u128> {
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

fn has_enclosing_parens(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'(' || bytes[bytes.len() - 1] != b')' {
        return false;
    }
    let mut depth = 0i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
        } else if in_double {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
        } else {
            match b {
                b'\'' => in_single = true,
                b'"' => in_double = true,
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return i == bytes.len() - 1;
                    }
                    if depth < 0 {
                        return false;
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    false
}

pub(super) fn format_mysql_alter_default(
    col: &ColumnSchema,
    default_is_sql_null: bool,
    target_sql_type: &str,
    source_engine: EngineType,
) -> String {
    if default_is_sql_null {
        return if col.nullable {
            " DEFAULT NULL".to_string()
        } else {
            String::new()
        };
    }
    let Some(raw_def) = col.default_value.as_deref() else {
        return String::new();
    };
    let trimmed = raw_def.trim();
    let upper = trimmed.to_ascii_uppercase();
    // Only treat `NULL` as SQL NULL when it is an unquoted expression; string literal `'NULL'`
    // has `default_is_sql_null == false` and `col.default_is_expr == false` and must stay `'NULL'`.
    if col.default_is_expr && upper == "NULL" {
        return if col.nullable {
            " DEFAULT NULL".to_string()
        } else {
            String::new()
        };
    }
    let target_parsed = crate::types::parse_sql_type(target_sql_type);
    let target_base = target_parsed.base_type.as_str();
    // MySQL forbids literal DEFAULT values on TEXT/BLOB/JSON columns
    if !col.default_is_expr
        && matches!(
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
        )
    {
        return String::new();
    }
    if upper.starts_with("CURRENT_TIMESTAMP")
        && (col.default_is_expr || matches!(target_base, "datetime" | "timestamp"))
    {
        // Align CURRENT_TIMESTAMP(fsp) precision with the mapped DATETIME/TIMESTAMP(fsp).
        if !matches!(target_base, "datetime" | "timestamp") {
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
    if parse_mysql_bit_literal(trimmed).is_some() {
        return format!(" DEFAULT {}", trimmed);
    }
    if matches!(target_base, "tinyint" | "bool" | "boolean") {
        if trimmed.eq_ignore_ascii_case("true") {
            return " DEFAULT '1'".to_string();
        }
        if trimmed.eq_ignore_ascii_case("false") {
            return " DEFAULT '0'".to_string();
        }
    }
    if col.default_is_expr {
        // Non-MySQL expression defaults (e.g. SQLite strftime(...), PG nextval(...)) are not valid MySQL syntax.
        if !source_engine.is_mysql_protocol() {
            return String::new();
        }
        if has_enclosing_parens(trimmed) {
            return format!(" DEFAULT {}", trimmed);
        }
        return format!(" DEFAULT ({})", trimmed);
    }
    if trimmed.starts_with("0000-00-00") {
        if matches!(target_base, "datetime" | "timestamp") {
            return " DEFAULT '1970-01-01 00:00:00'".to_string();
        }
        if target_base == "date" {
            return " DEFAULT '1970-01-01'".to_string();
        }
    }
    format!(" DEFAULT '{}'", escape_mysql_single_quoted(raw_def))
}

/// Strips exactly one matching outer quote pair (`` `...` `` or `"..."`) and unescapes doubled quotes.
pub(super) fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2 {
        if let Some(inner) = t.strip_prefix('`').and_then(|rest| rest.strip_suffix('`')) {
            return inner.replace("``", "`");
        }
        if let Some(inner) = t.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
            return inner.replace("\"\"", "\"");
        }
    }
    t.to_string()
}

pub(super) fn split_object_name(name: &ObjectName, default_db: &str) -> (String, String) {
    // `sqlparser::ast::Ident.value` is already unquoted and unescaped by `sqlparser`.
    let parts: Vec<String> = name.0.iter().map(|i| i.value.clone()).collect();
    match parts.as_slice() {
        [db, tbl] => (db.clone(), tbl.clone()),
        [tbl] => (default_db.to_string(), tbl.clone()),
        _ => {
            let tbl = parts.last().cloned().unwrap_or_default();
            let db = if parts.len() >= 2 {
                parts[parts.len() - 2].clone()
            } else {
                default_db.to_string()
            };
            (db, tbl)
        }
    }
}

pub(super) fn escape_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

pub(super) fn escape_ident_for_engine(s: &str, target_engine: EngineType) -> String {
    match target_engine {
        EngineType::Postgres
        | EngineType::Kingbase
        | EngineType::Snowflake
        | EngineType::Rustsql => {
            format!("\"{}\"", s.replace('"', "\"\""))
        }
        EngineType::Sqlserver => format!("[{}]", s.replace(']', "]]")),
        _ => escape_ident(s),
    }
}

pub(super) fn format_sqlserver_rename_column_sql(
    target_db: &str,
    target_table: &str,
    old_col: &str,
    new_col: &str,
) -> String {
    let obj = format!(
        "{}.{}.{}",
        escape_ident_for_engine(target_db, EngineType::Sqlserver),
        escape_ident_for_engine(target_table, EngineType::Sqlserver),
        escape_ident_for_engine(old_col, EngineType::Sqlserver)
    )
    .replace('\'', "''");
    let new_lit = new_col.replace('\'', "''");
    format!("EXEC sp_rename N'{}', N'{}', N'COLUMN';", obj, new_lit)
}

/// Matches MySQL `VIRTUAL` generated columns directly via AST (`generation_expr_mode != Stored`),
/// avoiding brittle string checks like `.contains("STORED")` that misclassify expressions containing
/// the word "stored" (CORE-P0-11).
pub(super) fn is_virtual_generated_option(opt: &ColumnOption) -> bool {
    matches!(
        opt,
        ColumnOption::Generated {
            generation_expr: Some(_),
            generation_expr_mode,
            ..
        } if !matches!(generation_expr_mode, Some(GeneratedExpressionMode::Stored))
    )
}

pub(super) fn unwrap_xsync_bit_expr(expr: &Expr) -> Option<String> {
    if let Expr::Function(func) = expr {
        if func.name.to_string().eq_ignore_ascii_case("__xsync_bit__") {
            if let sqlparser::ast::FunctionArguments::List(arg_list) = &func.args {
                if let [sqlparser::ast::FunctionArg::Unnamed(
                    sqlparser::ast::FunctionArgExpr::Expr(Expr::Value(
                        SqlValue::SingleQuotedString(bits),
                    )),
                )] = arg_list.args.as_slice()
                {
                    if !bits.is_empty() && bits.chars().all(|c| c == '0' || c == '1') {
                        return Some(format!("b'{}'", bits));
                    }
                }
            }
        }
    }
    None
}

/// Applies an AST `DEFAULT <expr>` onto `col` and returns `true` when the default is SQL `NULL`
/// (distinct from the 4-character string literal `'NULL'`).
pub(super) fn apply_default_expr_to_column(col: &mut ColumnSchema, expr: &Expr) -> bool {
    if let Some(bit_lit) = unwrap_xsync_bit_expr(expr) {
        col.default_value = Some(bit_lit);
        col.default_is_expr = false;
        return false;
    }
    match expr {
        Expr::Value(SqlValue::Null) => {
            col.default_value = None;
            col.default_is_expr = false;
            true
        }
        Expr::Value(SqlValue::SingleQuotedString(s))
        | Expr::Value(SqlValue::DoubleQuotedString(s))
        | Expr::Value(SqlValue::NationalStringLiteral(s)) => {
            col.default_value = Some(s.clone());
            col.default_is_expr = false;
            false
        }
        Expr::Value(SqlValue::SingleQuotedByteStringLiteral(bits)) => {
            col.default_value = Some(format!("b'{}'", bits));
            col.default_is_expr = false;
            false
        }
        Expr::Value(SqlValue::Number(n, _)) => {
            col.default_value = Some(n.clone());
            col.default_is_expr = false;
            false
        }
        Expr::Value(SqlValue::Boolean(b)) => {
            col.default_value = Some(if *b { "1" } else { "0" }.to_string());
            col.default_is_expr = false;
            false
        }
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } if matches!(inner.as_ref(), Expr::Value(SqlValue::Number(_, _))) => {
            col.default_value = Some(format!("-{}", inner));
            col.default_is_expr = false;
            false
        }
        other => {
            let s = other.to_string();
            if parse_mysql_bit_literal(&s).is_some() {
                col.default_value = Some(s);
                col.default_is_expr = false;
            } else {
                col.default_value = Some(s);
                col.default_is_expr = true;
            }
            false
        }
    }
}

pub(super) fn is_any_generated_option(opt: &ColumnOption) -> bool {
    matches!(
        opt,
        ColumnOption::Generated {
            generation_expr: Some(_),
            ..
        }
    )
}

pub(super) fn format_sqlserver_rename_table_sql(
    old_db: &str,
    old_tbl: &str,
    new_db: &str,
    new_tbl: &str,
) -> String {
    let old_s = escape_ident_for_engine(old_db, EngineType::Sqlserver);
    let old_t = escape_ident_for_engine(old_tbl, EngineType::Sqlserver);
    let new_s = escape_ident_for_engine(new_db, EngineType::Sqlserver);
    let new_lit = new_tbl.replace('\'', "''");
    if !old_db.eq_ignore_ascii_case(new_db) {
        if !old_tbl.eq_ignore_ascii_case(new_tbl) {
            let moved_obj = format!("{}.{}", new_s, old_t).replace('\'', "''");
            format!(
                "ALTER SCHEMA {} TRANSFER {}.{}; EXEC sp_rename N'{}', N'{}';",
                new_s, old_s, old_t, moved_obj, new_lit
            )
        } else {
            format!("ALTER SCHEMA {} TRANSFER {}.{};", new_s, old_s, old_t)
        }
    } else {
        let obj = format!("{}.{}", old_s, old_t).replace('\'', "''");
        format!("EXEC sp_rename N'{}', N'{}';", obj, new_lit)
    }
}

pub(super) fn format_rename_table_sql(
    target_engine: EngineType,
    old_db: &str,
    old_tbl: &str,
    new_db: &str,
    new_tbl: &str,
    prefer_alter_syntax: bool,
) -> Option<String> {
    if !target_engine.is_relational_sql() {
        return None;
    }
    match target_engine {
        EngineType::Doris => Some(format!(
            "ALTER TABLE {}.{} RENAME {}",
            escape_ident(old_db),
            escape_ident(old_tbl),
            escape_ident(new_tbl)
        )),
        EngineType::Mysql | EngineType::Oceanbase => {
            if prefer_alter_syntax {
                Some(format!(
                    "ALTER TABLE {}.{} RENAME TO {}.{}",
                    escape_ident(old_db),
                    escape_ident(old_tbl),
                    escape_ident(new_db),
                    escape_ident(new_tbl)
                ))
            } else {
                Some(format!(
                    "RENAME TABLE {}.{} TO {}.{}",
                    escape_ident(old_db),
                    escape_ident(old_tbl),
                    escape_ident(new_db),
                    escape_ident(new_tbl)
                ))
            }
        }
        EngineType::Postgres | EngineType::Kingbase => Some(format_postgres_rename_table_sql(
            old_db, old_tbl, new_db, new_tbl,
        )),
        EngineType::Clickhouse => Some(format!(
            "RENAME TABLE {}.{} TO {}.{}",
            escape_ident_for_engine(old_db, EngineType::Clickhouse),
            escape_ident_for_engine(old_tbl, EngineType::Clickhouse),
            escape_ident_for_engine(new_db, EngineType::Clickhouse),
            escape_ident_for_engine(new_tbl, EngineType::Clickhouse)
        )),
        EngineType::Snowflake => Some(format!(
            "ALTER TABLE {}.{} RENAME TO {}.{}",
            escape_ident_for_engine(old_db, EngineType::Snowflake),
            escape_ident_for_engine(old_tbl, EngineType::Snowflake),
            escape_ident_for_engine(new_db, EngineType::Snowflake),
            escape_ident_for_engine(new_tbl, EngineType::Snowflake)
        )),
        EngineType::Sqlserver => Some(format_sqlserver_rename_table_sql(
            old_db, old_tbl, new_db, new_tbl,
        )),
        EngineType::Rustsql => Some(format!(
            "ALTER TABLE {}.{} RENAME TO {}",
            escape_ident_for_engine(old_db, EngineType::Rustsql),
            escape_ident_for_engine(old_tbl, EngineType::Rustsql),
            escape_ident_for_engine(new_tbl, EngineType::Rustsql)
        )),
        _ => None,
    }
}

pub(super) fn format_postgres_rename_table_sql(
    old_db: &str,
    old_tbl: &str,
    new_db: &str,
    new_tbl: &str,
) -> String {
    let old_s = escape_ident_for_engine(old_db, EngineType::Postgres);
    let old_t = escape_ident_for_engine(old_tbl, EngineType::Postgres);
    let new_s = escape_ident_for_engine(new_db, EngineType::Postgres);
    let new_t = escape_ident_for_engine(new_tbl, EngineType::Postgres);
    if old_db != new_db {
        if old_tbl != new_tbl {
            format!(
                "ALTER TABLE {}.{} SET SCHEMA {}; ALTER TABLE {}.{} RENAME TO {}",
                old_s, old_t, new_s, new_s, old_t, new_t
            )
        } else {
            format!("ALTER TABLE {}.{} SET SCHEMA {}", old_s, old_t, new_s)
        }
    } else {
        format!("ALTER TABLE {}.{} RENAME TO {}", old_s, old_t, new_t)
    }
}

pub(super) fn extract_column_from_def(col_def: &sqlparser::ast::ColumnDef) -> (ColumnSchema, bool) {
    let raw_type = col_def.data_type.to_string();
    let mut col = ColumnSchema::from_raw_type(col_def.name.value.clone(), raw_type);
    let mut default_is_sql_null = false;
    let mut on_update_expr: Option<String> = None;
    for opt in &col_def.options {
        match &opt.option {
            ColumnOption::Null => col.nullable = true,
            ColumnOption::NotNull => col.nullable = false,
            ColumnOption::Default(expr) => {
                default_is_sql_null = apply_default_expr_to_column(&mut col, expr);
            }
            ColumnOption::OnUpdate(expr) => {
                on_update_expr = Some(expr.to_string());
            }
            ColumnOption::Comment(cmt) => {
                col.comment = Some(cmt.clone());
            }
            ColumnOption::Unique {
                is_primary: true, ..
            } => {
                col.is_primary_key = true;
                col.nullable = false;
            }
            ColumnOption::DialectSpecific(tokens) => {
                if tokens
                    .iter()
                    .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT"))
                {
                    col.auto_increment = true;
                }
            }
            o if is_any_generated_option(o) => {
                col.is_generated = true;
                col.is_virtual_generated = is_virtual_generated_option(o);
            }
            _ => {}
        }
    }
    if let Some(upd) = on_update_expr {
        if let Some(ref cur_def) = col.default_value {
            if !cur_def.to_ascii_uppercase().contains("ON UPDATE") {
                col.default_value = Some(format!("{} ON UPDATE {}", cur_def, upd));
            }
        }
    }
    (col, default_is_sql_null)
}
