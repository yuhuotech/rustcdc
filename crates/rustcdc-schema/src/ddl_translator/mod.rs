mod create_table;
mod evolve;
mod lexer;
mod partition_rename;
mod preprocess;
mod sql_ast;
mod translate;

#[cfg(test)]
mod tests;

pub use create_table::parse_mysql_create_table_schema;
pub use evolve::evolve_source_schema_from_mysql_ddl;
pub use translate::{
    translate_ddl_with_source_engine, translate_mysql_ddl, translate_mysql_ddl_with_context,
    translate_mysql_ddl_with_target_schema,
};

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

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn starts_with_missing_phrase(s: &str) -> bool {
    let s = s.trim_start();
    let s = s
        .strip_prefix("is ")
        .or_else(|| s.strip_prefix("was "))
        .unwrap_or(s)
        .trim_start();
    s.starts_with("doesn't exist")
        || s.starts_with("does not exist")
        || s.starts_with("not exist")
        || s.starts_with("not found")
}

fn starts_with_already_exists_phrase(s: &str) -> bool {
    let s = s.trim_start();
    let s = s
        .strip_prefix("is ")
        .or_else(|| s.strip_prefix("was "))
        .unwrap_or(s)
        .trim_start();
    s.starts_with("already exist") || s.starts_with("already used")
}

fn consume_sql_object_name(s: &str) -> Option<&str> {
    let s = s.trim_start();
    let first = s.as_bytes().first().copied()?;
    match first {
        b'\'' | b'"' | b'`' => {
            let q = first as char;
            let mut cur = s;
            let mut consumed = false;
            while let Some(inner) = cur.strip_prefix(q) {
                let Some(close) = inner.find(q) else {
                    consumed = false;
                    break;
                };
                consumed = true;
                cur = &inner[close + 1..];
                if let Some(after_dot) = cur.strip_prefix('.') {
                    cur = after_dot;
                    continue;
                }
                break;
            }
            consumed.then_some(cur)
        }
        b'[' => s.find(']').map(|close| &s[close + 1..]),
        _ if is_ident_byte(first) => {
            let len = s
                .bytes()
                .take_while(|&b| is_ident_byte(b) || b == b'.' || b == b'-')
                .count();
            Some(&s[len..])
        }
        _ => None,
    }
}

/// Checks whether an already-lowercased database error message reports `subject`
/// (`table`, `relation`, `database`, `schema`, `column`, `partition`) followed by a phrase
/// matched by `phrase_match`, without falsely matching SQL statement prefixes such as
/// `ALTER TABLE ...`, `ADD COLUMN ... COMMENT 'already exists'`, or
/// `column "c" of relation "t" does not exist`.
fn contains_subject_with_phrase(
    lower: &str,
    subject: &str,
    phrase_match: fn(&str) -> bool,
) -> bool {
    let bytes = lower.as_bytes();
    let mut search_from = 0usize;
    while let Some(rel) = lower[search_from..].find(subject) {
        let start = search_from + rel;
        let end = start + subject.len();
        search_from = end;

        if start > 0 && is_ident_byte(bytes[start - 1]) {
            continue;
        }
        if end < bytes.len() && is_ident_byte(bytes[end]) {
            continue;
        }

        let before = lower[..start].trim_end();
        let preceded_by_verb_or_prep = before
            .rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
            .is_some_and(|prev| {
                matches!(
                    prev,
                    "alter"
                        | "create"
                        | "drop"
                        | "truncate"
                        | "rename"
                        | "add"
                        | "modify"
                        | "change"
                        | "of"
                        | "in"
                        | "from"
                )
            });
        if preceded_by_verb_or_prep {
            continue;
        }

        let after = lower[end..].trim_start();
        if phrase_match(after) {
            return true;
        }

        let after_opt_name = after
            .strip_prefix("name")
            .filter(|rest| rest.as_bytes().first().is_some_and(|&b| !is_ident_byte(b)))
            .map(str::trim_start)
            .unwrap_or(after);

        if let Some(tail) = consume_sql_object_name(after_opt_name) {
            let tail = tail.strip_prefix("'s").unwrap_or(tail);
            if phrase_match(tail) {
                return true;
            }
            let trimmed_tail = tail.trim_start();
            let after_owner = trimmed_tail
                .strip_prefix("of relation")
                .or_else(|| trimmed_tail.strip_prefix("in table"))
                .or_else(|| trimmed_tail.strip_prefix("of table"))
                .filter(|rest| rest.as_bytes().first().is_some_and(|&b| !is_ident_byte(b)))
                .and_then(consume_sql_object_name);
            if let Some(owner_tail) = after_owner {
                if phrase_match(owner_tail) {
                    return true;
                }
            }
        }
    }
    false
}

/// Returns true when a lowercased error message indicates a missing target table across
/// MySQL, Doris, PostgreSQL, and SQLite/RustSQL without being confused by `ALTER TABLE ...`
/// wrappers or column-not-found messages.
pub fn is_missing_table_error(lower: &str) -> bool {
    lower.contains("unknown table")
        || lower.contains("no such table")
        || lower.contains("can't find table")
        || lower.contains("cannot find table")
        || lower.contains("failed to find table")
        || contains_subject_with_phrase(lower, "table", starts_with_missing_phrase)
        || contains_subject_with_phrase(lower, "relation", starts_with_missing_phrase)
}

/// Returns true when a lowercased error message indicates a missing database or schema.
pub fn is_missing_database_or_schema_error(lower: &str) -> bool {
    lower.contains("unknown database")
        || lower.contains("unknown schema")
        || lower.contains("can't find database")
        || lower.contains("cannot find database")
        || lower.contains("failed to find database")
        || contains_subject_with_phrase(lower, "database", starts_with_missing_phrase)
        || contains_subject_with_phrase(lower, "schema", starts_with_missing_phrase)
}

/// Returns true when a lowercased error message indicates the target table already exists,
/// without being confused by `ALTER TABLE ... COMMENT 'already exists'`.
pub fn is_table_already_exists_error(lower: &str) -> bool {
    contains_subject_with_phrase(lower, "table", starts_with_already_exists_phrase)
        || contains_subject_with_phrase(lower, "relation", starts_with_already_exists_phrase)
}

/// Evaluates whether a DDL execution error on the target database should be ignored or fatal
/// according to WeData's 4-option `DdlErrorPolicy`.
pub fn evaluate_ddl_error(policy: DdlErrorPolicy, error_msg: &str) -> DdlErrorDecision {
    let lower = error_msg.to_ascii_lowercase();

    // Never treat fatal missing-object / permission / key-column drop errors as idempotent success.
    let is_fatal_non_idempotent = is_missing_database_or_schema_error(&lower)
        || is_missing_table_error(&lower)
        || lower.contains("can't drop key column")
        || lower.contains("cannot drop key column")
        || lower.contains("can not drop key column")
        || lower.contains("can't delete all columns")
        || lower.contains("cannot drop all columns")
        || lower.contains("access denied")
        || lower.contains("permission denied");

    let is_consistent_idempotent = !is_fatal_non_idempotent
        && (lower.contains("duplicate column")
            || lower.contains("unknown column")
            || lower.contains("no such column")
            || lower.contains("check that column/key exists")
            || (lower.contains("can't drop column") && lower.contains("check that it exists"))
            || lower.contains("nothing is changed")
            || contains_subject_with_phrase(&lower, "column", starts_with_already_exists_phrase)
            || contains_subject_with_phrase(&lower, "column", starts_with_missing_phrase)
            || contains_subject_with_phrase(&lower, "partition", starts_with_already_exists_phrase)
            || contains_subject_with_phrase(&lower, "partition", starts_with_missing_phrase)
            || is_table_already_exists_error(&lower));

    let is_compatible = is_consistent_idempotent
        || (!is_fatal_non_idempotent
            && (lower.contains("can not shorten")
                || lower.contains("cannot shorten")
                || lower.contains("can not change")
                || lower.contains("cannot change")
                || lower.contains("type is same")));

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
