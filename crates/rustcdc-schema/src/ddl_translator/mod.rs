mod evolve;
mod lexer;
mod partition_rename;
mod preprocess;
mod sql_ast;
mod translate;

#[cfg(test)]
mod tests;

pub use evolve::evolve_source_schema_from_mysql_ddl;
pub use translate::{translate_mysql_ddl, translate_mysql_ddl_with_context};

use rustcdc_protocol::{DdlAction, DdlErrorPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlEventKind {
    CreateTable,
    DropTable,
    RenameTable,
    GhostCutOver,
    TruncateTable,
    DropPartition,
    TruncatePartition,
    AddColumn,
    DropColumn,
    RenameColumn,
    ModifyColumn,
    AlterDefault,
    UnparsedAlter,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranslatedDdlOp {
    pub kind: DdlEventKind,
    pub source_db: String,
    pub source_table: String,
    /// For `RenameTable`, carries the renamed `(new_source_db, new_source_table)`.
    pub new_source_table: Option<(String, String)>,
    pub action: DdlAction,
    pub target_sql: Option<String>,
    pub description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlErrorDecision {
    Ignore,
    Fail,
}

/// Evaluates whether a DDL execution error on the target database should be ignored or fatal
/// according to WeData's 4-option `DdlErrorPolicy`.
pub fn evaluate_ddl_error(policy: DdlErrorPolicy, error_msg: &str) -> DdlErrorDecision {
    let lower = error_msg.to_ascii_lowercase();
    let is_consistent_idempotent = lower.contains("duplicate column")
        || lower.contains("already exists")
        || lower.contains("doesn't exist")
        || lower.contains("does not exist")
        || lower.contains("unknown column")
        || lower.contains("can't drop")
        || lower.contains("nothing is changed");

    let is_compatible = is_consistent_idempotent
        || lower.contains("can not shorten")
        || lower.contains("cannot shorten")
        || lower.contains("can not change")
        || lower.contains("type is same");

    match policy {
        DdlErrorPolicy::AllError => DdlErrorDecision::Fail,
        DdlErrorPolicy::IgnoreIfConsistent => {
            if is_consistent_idempotent {
                DdlErrorDecision::Ignore
            } else {
                DdlErrorDecision::Fail
            }
        }
        DdlErrorPolicy::IgnoreIfCompatible => {
            if is_compatible {
                DdlErrorDecision::Ignore
            } else {
                DdlErrorDecision::Fail
            }
        }
        DdlErrorPolicy::IgnoreAll => DdlErrorDecision::Ignore,
    }
}

/// Builds a safe regex-guarded PostgreSQL/Kingbase `USING` fallback statement when
/// `ALTER TABLE ... ALTER COLUMN ... TYPE ...` fails with SQLSTATE `42804`
/// (`cannot be cast automatically to type ...`).
pub fn build_pg_safe_using_alter_sql(ddl: &str) -> Option<String> {
    let trimmed = ddl.trim().trim_end_matches(';').trim();
    if trimmed.to_ascii_uppercase().contains(" USING ") {
        return None;
    }
    static RE_PG_ALTER_TYPE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = RE_PG_ALTER_TYPE.get_or_init(|| {
        regex::Regex::new(
            r#"(?is)^(ALTER\s+TABLE\s+.+?\s+ALTER\s+COLUMN\s+("(?:[^"]|"")+"|[A-Za-z0-9_$]+)\s+TYPE\s+(.+))$"#,
        )
        .expect("valid pg alter type regex")
    });
    let caps = re.captures(trimmed)?;
    let prefix = caps.get(1)?.as_str();
    let col_ident = caps.get(2)?.as_str();
    let target_type = caps.get(3)?.as_str().trim();
    let base = crate::types::parse_sql_type(target_type).base_type;
    let using_expr = match base.as_str() {
        "smallint" | "int2" | "integer" | "int" | "int4" | "bigint" | "int8" => format!(
            "CASE WHEN btrim({col}::text) ~ '^-?[0-9]+$' THEN btrim({col}::text)::{ty} ELSE NULL END",
            col = col_ident,
            ty = target_type
        ),
        "numeric" | "decimal" | "real" | "float4" | "double" | "double precision" | "float8" => format!(
            "CASE WHEN btrim({col}::text) ~ '^-?[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?$' THEN btrim({col}::text)::{ty} ELSE NULL END",
            col = col_ident,
            ty = target_type
        ),
        "boolean" | "bool" => format!(
            "CASE WHEN lower(btrim({col}::text)) IN ('1','t','true','y','yes','on') THEN TRUE WHEN lower(btrim({col}::text)) IN ('0','f','false','n','no','off') THEN FALSE ELSE NULL END",
            col = col_ident
        ),
        "date" => format!(
            "CASE WHEN btrim({col}::text) ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' THEN btrim({col}::text)::{ty} ELSE NULL END",
            col = col_ident,
            ty = target_type
        ),
        "timestamp"
        | "timestamptz"
        | "timestamp with time zone"
        | "timestamp without time zone" => format!(
            "CASE WHEN btrim({col}::text) ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' THEN btrim({col}::text)::{ty} ELSE NULL END",
            col = col_ident,
            ty = target_type
        ),
        "json" => format!(
            "CASE WHEN left(btrim({col}::text), 1) IN ('{{','[') THEN btrim({col}::text)::{ty} ELSE to_json({col}::text) END",
            col = col_ident,
            ty = target_type
        ),
        "jsonb" => format!(
            "CASE WHEN left(btrim({col}::text), 1) IN ('{{','[') THEN btrim({col}::text)::{ty} ELSE to_jsonb({col}::text) END",
            col = col_ident,
            ty = target_type
        ),
        _ => format!("{col}::{ty}", col = col_ident, ty = target_type),
    };
    Some(format!("{prefix} USING {using_expr}"))
}
