use super::lexer::strip_leading_sql_comments;
use crate::types::ColumnSchema;
use regex::Regex;
use sqlparser::ast::{
    ColumnOption, Expr, GeneratedExpressionMode, ObjectName, UnaryOperator, Value as SqlValue,
};
use std::sync::OnceLock;
use rustcdc_protocol::EngineType;

pub(super) fn extract_fallback_ddl_target(sql: &str, default_db: &str) -> Option<(String, String)> {
    static RE_FALLBACK: OnceLock<Regex> = OnceLock::new();
    let re = RE_FALLBACK.get_or_init(|| {
        Regex::new(
            r#"(?i)^(?:ALTER|DROP|TRUNCATE|CREATE)\s+TABLE\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?(`[^`]+`|"[^"]+"|[A-Za-z0-9_$]+)(?:\s*\.\s*(`[^`]+`|"[^"]+"|[A-Za-z0-9_$]+))?"#,
        )
        .expect("valid fallback ddl regex")
    });
    let caps = re.captures(strip_leading_sql_comments(sql))?;
    let first = unquote_ident(caps.get(1)?.as_str());
    if let Some(second) = caps.get(2) {
        Some((first, unquote_ident(second.as_str())))
    } else {
        Some((default_db.to_string(), first))
    }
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

pub(super) fn format_mysql_alter_default(col: &ColumnSchema, default_is_sql_null: bool) -> String {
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
    if upper.starts_with("CURRENT_TIMESTAMP") {
        return format!(" DEFAULT {}", trimmed);
    }
    if parse_mysql_bit_literal(trimmed).is_some() {
        return format!(" DEFAULT {}", trimmed);
    }
    if col.default_is_expr {
        if trimmed.starts_with('(') && trimmed.ends_with(')') {
            return format!(" DEFAULT {}", trimmed);
        }
        return format!(" DEFAULT ({})", trimmed);
    }
    if trimmed.starts_with("0000-00-00") {
        if matches!(col.data_type.as_str(), "datetime" | "timestamp") {
            return " DEFAULT '1970-01-01 00:00:00'".to_string();
        }
        if col.data_type == "date" {
            return " DEFAULT '1970-01-01'".to_string();
        }
    }
    format!(" DEFAULT '{}'", escape_mysql_single_quoted(raw_def))
}
pub(super) fn unquote_ident(s: &str) -> String {
    s.trim().trim_matches('`').trim_matches('"').to_string()
}

pub(super) fn split_object_name(name: &ObjectName, default_db: &str) -> (String, String) {
    let parts: Vec<String> = name.0.iter().map(|i| unquote_ident(&i.value)).collect();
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
        EngineType::Postgres | EngineType::Kingbase => format!("\"{}\"", s.replace('"', "\"\"")),
        EngineType::Sqlserver => format!("[{}]", s.replace(']', "]]")),
        _ => escape_ident(s),
    }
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

pub(super) fn is_virtual_generated_column(column_def: &sqlparser::ast::ColumnDef) -> bool {
    column_def
        .options
        .iter()
        .any(|opt| is_virtual_generated_option(&opt.option))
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
    let mut col = ColumnSchema::from_raw_type(unquote_ident(&col_def.name.value), raw_type);
    let mut default_is_sql_null = false;
    for opt in &col_def.options {
        match &opt.option {
            ColumnOption::Null => col.nullable = true,
            ColumnOption::NotNull => col.nullable = false,
            ColumnOption::Default(expr) => {
                default_is_sql_null = apply_default_expr_to_column(&mut col, expr);
            }
            ColumnOption::Comment(cmt) => {
                col.comment = Some(cmt.clone());
            }
            o if is_any_generated_option(o) => {
                col.is_generated = true;
            }
            _ => {}
        }
    }
    (col, default_is_sql_null)
}
pub(super) fn split_dotted(raw: &str, default_db: &str) -> (String, String) {
    if let Some((db, tbl)) = raw.split_once('.') {
        (unquote_ident(db), unquote_ident(tbl))
    } else {
        (default_db.to_string(), unquote_ident(raw))
    }
}
