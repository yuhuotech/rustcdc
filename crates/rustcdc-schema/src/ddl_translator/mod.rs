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
