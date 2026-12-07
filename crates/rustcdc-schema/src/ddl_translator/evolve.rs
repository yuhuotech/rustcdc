use super::preprocess::preprocess_mysql_alter_ddl_plan;
use super::sql_ast::{
    apply_default_expr_to_column, extract_column_from_def, is_any_generated_option,
    is_virtual_generated_column, is_virtual_generated_option, split_object_name, unquote_ident,
};
use crate::types::{ColumnSchema, TableSchema};
use sqlparser::ast::{AlterTableOperation, ColumnOption, MySQLColumnPosition, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

fn reposition_column(
    columns: &mut Vec<ColumnSchema>,
    current_idx: usize,
    column_position: Option<MySQLColumnPosition>,
) {
    let Some(pos_spec) = column_position else {
        return;
    };
    let col = columns.remove(current_idx);
    match pos_spec {
        MySQLColumnPosition::First => columns.insert(0, col),
        MySQLColumnPosition::After(after_ident) => {
            let after_name = unquote_ident(&after_ident.value);
            if let Some(pos) = columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&after_name))
            {
                columns.insert(pos + 1, col);
            } else {
                columns.push(col);
            }
        }
    }
}

/// Evolves a cached source `TableSchema` in-memory strictly at the binlog DDL's point in time.
/// Prevents binlog column-ordinal drift when back-to-back `ALTER TABLE` statements (e.g.
/// `ADD COLUMN` -> `INSERT` -> `DROP COLUMN` or `MODIFY COLUMN ... FIRST/AFTER`) execute on source
/// ahead of live introspection.
pub fn evolve_source_schema_from_mysql_ddl(
    schema: &mut TableSchema,
    sql: &str,
    default_source_db: &str,
) -> bool {
    let plan = preprocess_mysql_alter_ddl_plan(sql, default_source_db);
    let Some(cleaned) = plan.sql else {
        return false;
    };
    let dialect = MySqlDialect {};
    let Ok(stmts) = Parser::parse_sql(&dialect, &cleaned) else {
        return false;
    };
    // Evolve on a working copy so an unresolvable op (e.g. VIRTUAL -> STORED materialization of
    // an absent column whose ordinal is unknown) returns `false` without leaving `schema` half-mutated.
    let mut working = schema.clone();
    let mut changed = false;
    for stmt in stmts {
        let Statement::AlterTable { name, operations, .. } = stmt else {
            continue;
        };
        let (sdb, stbl) = split_object_name(&name, default_source_db);
        if !sdb.eq_ignore_ascii_case(&working.database)
            || !stbl.eq_ignore_ascii_case(&working.table)
        {
            continue;
        }
        for op in operations {
            match op {
                AlterTableOperation::AddColumn {
                    column_def,
                    column_position,
                    ..
                } => {
                    // MySQL omits VIRTUAL generated columns from Binlog TableMapEvent/RowsEvent
                    if is_virtual_generated_column(&column_def) {
                        continue;
                    }
                    let (col, _) = extract_column_from_def(&column_def);
                    working
                        .columns
                        .retain(|c| !c.name.eq_ignore_ascii_case(&col.name));
                    match column_position {
                        Some(MySQLColumnPosition::First) => working.columns.insert(0, col),
                        Some(MySQLColumnPosition::After(after_ident)) => {
                            let after_name = unquote_ident(&after_ident.value);
                            if let Some(pos) = working
                                .columns
                                .iter()
                                .position(|c| c.name.eq_ignore_ascii_case(&after_name))
                            {
                                working.columns.insert(pos + 1, col);
                            } else {
                                working.columns.push(col);
                            }
                        }
                        None => working.columns.push(col),
                    }
                    changed = true;
                }
                AlterTableOperation::DropColumn { column_name, .. } => {
                    let cname = unquote_ident(&column_name.value);
                    let before = working.columns.len();
                    working
                        .columns
                        .retain(|c| !c.name.eq_ignore_ascii_case(&cname));
                    working
                        .primary_keys
                        .retain(|p| !p.eq_ignore_ascii_case(&cname));
                    // CONN-P1-3: Drop any unique key referencing the dropped column so stale or
                    // narrowed non-unique prefixes are never retained.
                    working
                        .unique_keys
                        .retain(|uk| !uk.iter().any(|k| k.eq_ignore_ascii_case(&cname)));
                    if working.columns.len() != before {
                        changed = true;
                    }
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_c = unquote_ident(&old_column_name.value);
                    let new_c = unquote_ident(&new_column_name.value);
                    for col in &mut working.columns {
                        if col.name.eq_ignore_ascii_case(&old_c) {
                            col.name = new_c.clone();
                            changed = true;
                        }
                    }
                    for pk in &mut working.primary_keys {
                        if pk.eq_ignore_ascii_case(&old_c) {
                            *pk = new_c.clone();
                        }
                    }
                    for uk in &mut working.unique_keys {
                        for k in uk.iter_mut() {
                            if k.eq_ignore_ascii_case(&old_c) {
                                *k = new_c.clone();
                            }
                        }
                    }
                }
                AlterTableOperation::ChangeColumn {
                    old_name,
                    new_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let old_c = unquote_ident(&old_name.value);
                    let new_c = unquote_ident(&new_name.value);
                    if options.iter().any(is_virtual_generated_option) {
                        let before = working.columns.len();
                        working
                            .columns
                            .retain(|c| !c.name.eq_ignore_ascii_case(&old_c));
                        working
                            .primary_keys
                            .retain(|p| !p.eq_ignore_ascii_case(&old_c));
                        working
                            .unique_keys
                            .retain(|uk| !uk.iter().any(|k| k.eq_ignore_ascii_case(&old_c)));
                        if working.columns.len() != before {
                            changed = true;
                        }
                        continue;
                    }
                    let Some(idx) = working
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(&old_c))
                    else {
                        // CONN-P1-3: Target column absent from cached schema (e.g. VIRTUAL
                        // GENERATED materialized into STORED/normal column) — return `false`
                        // instead of silently no-oping with stale binlog ordinals.
                        return false;
                    };
                    let existing = &working.columns[idx];
                    let mut updated =
                        ColumnSchema::from_raw_type(new_c.clone(), data_type.to_string());
                    updated.is_primary_key = existing.is_primary_key;
                    updated.pk_ordinal = existing.pk_ordinal;
                    updated.auto_increment = existing.auto_increment;
                    for o in &options {
                        match o {
                            ColumnOption::Null => updated.nullable = true,
                            ColumnOption::NotNull => updated.nullable = false,
                            ColumnOption::Comment(c) => updated.comment = Some(c.clone()),
                            ColumnOption::Default(expr) => {
                                let _ = apply_default_expr_to_column(&mut updated, expr);
                            }
                            other if is_any_generated_option(other) => {
                                updated.is_generated = true;
                            }
                            _ => {}
                        }
                    }
                    working.columns[idx] = updated;
                    reposition_column(&mut working.columns, idx, column_position);
                    for pk in &mut working.primary_keys {
                        if pk.eq_ignore_ascii_case(&old_c) {
                            *pk = new_c.clone();
                        }
                    }
                    for uk in &mut working.unique_keys {
                        for k in uk.iter_mut() {
                            if k.eq_ignore_ascii_case(&old_c) {
                                *k = new_c.clone();
                            }
                        }
                    }
                    changed = true;
                }
                AlterTableOperation::ModifyColumn {
                    col_name,
                    data_type,
                    options,
                    column_position,
                } => {
                    let cname = unquote_ident(&col_name.value);
                    if options.iter().any(is_virtual_generated_option) {
                        let before = working.columns.len();
                        working
                            .columns
                            .retain(|c| !c.name.eq_ignore_ascii_case(&cname));
                        working
                            .primary_keys
                            .retain(|p| !p.eq_ignore_ascii_case(&cname));
                        working
                            .unique_keys
                            .retain(|uk| !uk.iter().any(|k| k.eq_ignore_ascii_case(&cname)));
                        if working.columns.len() != before {
                            changed = true;
                        }
                        continue;
                    }
                    let Some(idx) = working
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(&cname))
                    else {
                        // CONN-P1-3: Target column absent from cached schema (e.g. VIRTUAL ->
                        // STORED/normal materialization) — return `false` instead of silent no-op.
                        return false;
                    };
                    let existing = &working.columns[idx];
                    let mut updated =
                        ColumnSchema::from_raw_type(existing.name.clone(), data_type.to_string());
                    updated.is_primary_key = existing.is_primary_key;
                    updated.pk_ordinal = existing.pk_ordinal;
                    updated.auto_increment = existing.auto_increment;
                    for o in &options {
                        match o {
                            ColumnOption::Null => updated.nullable = true,
                            ColumnOption::NotNull => updated.nullable = false,
                            ColumnOption::Comment(c) => updated.comment = Some(c.clone()),
                            ColumnOption::Default(expr) => {
                                let _ = apply_default_expr_to_column(&mut updated, expr);
                            }
                            other if is_any_generated_option(other) => {
                                updated.is_generated = true;
                            }
                            _ => {}
                        }
                    }
                    working.columns[idx] = updated;
                    reposition_column(&mut working.columns, idx, column_position);
                    changed = true;
                }
                _ => {}
            }
        }
    }
    if changed {
        *schema = working;
    }
    changed
}
