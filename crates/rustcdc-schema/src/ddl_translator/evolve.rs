use super::preprocess::preprocess_mysql_alter_ddl_plan;
use super::sql_ast::{
    apply_default_expr_to_column, extract_column_from_def, is_any_generated_option,
    is_virtual_generated_option, split_object_name,
};
use crate::types::{ColumnSchema, TableSchema};
use sqlparser::ast::{AlterTableOperation, ColumnOption, MySQLColumnPosition, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

fn reposition_column(
    columns: &mut Vec<ColumnSchema>,
    current_idx: usize,
    column_position: Option<MySQLColumnPosition>,
) -> bool {
    let Some(pos_spec) = column_position else {
        return true;
    };
    let col = columns.remove(current_idx);
    match pos_spec {
        MySQLColumnPosition::First => {
            columns.insert(0, col);
            true
        }
        MySQLColumnPosition::After(after_ident) => {
            let after_name = &after_ident.value;
            if let Some(pos) = columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(after_name))
            {
                columns.insert(pos + 1, col);
                true
            } else {
                false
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
    // an absent column, missing AFTER target, or PK/constraint changes) returns `false` without
    // leaving `schema` half-mutated.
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
                AlterTableOperation::AddConstraint { .. }
                | AlterTableOperation::DropPrimaryKey
                | AlterTableOperation::DropConstraint { .. } => {
                    // Constraint / PK mutations require live re-introspection.
                    return false;
                }
                AlterTableOperation::AddColumn {
                    column_def,
                    column_position,
                    ..
                } => {
                    if column_def
                        .options
                        .iter()
                        .any(|o| matches!(o.option, ColumnOption::Unique { is_primary: true, .. }))
                    {
                        return false;
                    }
                    // Keep both VIRTUAL and STORED generated columns so cached source_schema
                    // ordinals stay 1:1 aligned with Oracle MySQL / TXSQL Binlog row images.
                    let (col, _) = extract_column_from_def(&column_def);
                    working
                        .columns
                        .retain(|c| !c.name.eq_ignore_ascii_case(&col.name));
                    match column_position {
                        Some(MySQLColumnPosition::First) => working.columns.insert(0, col),
                        Some(MySQLColumnPosition::After(after_ident)) => {
                            let after_name = &after_ident.value;
                            if let Some(pos) = working
                                .columns
                                .iter()
                                .position(|c| c.name.eq_ignore_ascii_case(after_name))
                            {
                                working.columns.insert(pos + 1, col);
                            } else {
                                return false;
                            }
                        }
                        None => working.columns.push(col),
                    }
                    changed = true;
                }
                AlterTableOperation::DropColumn {
                    column_name,
                    if_exists,
                    ..
                } => {
                    let cname = &column_name.value;
                    let before = working.columns.len();
                    working
                        .columns
                        .retain(|c| !c.name.eq_ignore_ascii_case(cname));
                    working
                        .primary_keys
                        .retain(|p| !p.eq_ignore_ascii_case(cname));
                    // CONN-P1-3: Drop any unique key referencing the dropped column so stale or
                    // narrowed non-unique prefixes are never retained.
                    working
                        .unique_keys
                        .retain(|uk| !uk.iter().any(|k| k.eq_ignore_ascii_case(cname)));
                    if working.columns.len() != before {
                        changed = true;
                    } else if !if_exists {
                        // Missing column indicates cached source schema already drifted; force re-introspection.
                        return false;
                    }
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_c = &old_column_name.value;
                    let new_c = &new_column_name.value;
                    let mut found = false;
                    for col in &mut working.columns {
                        if col.name.eq_ignore_ascii_case(old_c) {
                            col.name = new_c.clone();
                            found = true;
                            changed = true;
                        }
                    }
                    if !found {
                        return false;
                    }
                    for pk in &mut working.primary_keys {
                        if pk.eq_ignore_ascii_case(old_c) {
                            *pk = new_c.clone();
                        }
                    }
                    for uk in &mut working.unique_keys {
                        for k in uk.iter_mut() {
                            if k.eq_ignore_ascii_case(old_c) {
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
                    if options
                        .iter()
                        .any(|o| matches!(o, ColumnOption::Unique { is_primary: true, .. }))
                    {
                        return false;
                    }
                    let old_c = &old_name.value;
                    let new_c = &new_name.value;
                    let Some(idx) = working
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(old_c))
                    else {
                        return false;
                    };
                    let existing = &working.columns[idx];
                    let mut updated =
                        ColumnSchema::from_raw_type(new_c.clone(), data_type.to_string());
                    updated.is_primary_key = existing.is_primary_key
                        || working
                            .primary_keys
                            .iter()
                            .any(|pk| pk.eq_ignore_ascii_case(old_c));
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
                                updated.is_virtual_generated = is_virtual_generated_option(other);
                            }
                            _ => {}
                        }
                    }
                    if updated.is_primary_key {
                        updated.nullable = false;
                    }
                    working.columns[idx] = updated;
                    if !reposition_column(&mut working.columns, idx, column_position) {
                        return false;
                    }
                    for pk in &mut working.primary_keys {
                        if pk.eq_ignore_ascii_case(old_c) {
                            *pk = new_c.clone();
                        }
                    }
                    for uk in &mut working.unique_keys {
                        for k in uk.iter_mut() {
                            if k.eq_ignore_ascii_case(old_c) {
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
                    if options
                        .iter()
                        .any(|o| matches!(o, ColumnOption::Unique { is_primary: true, .. }))
                    {
                        return false;
                    }
                    let cname = &col_name.value;
                    let Some(idx) = working
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(cname))
                    else {
                        return false;
                    };
                    let existing = &working.columns[idx];
                    let mut updated =
                        ColumnSchema::from_raw_type(existing.name.clone(), data_type.to_string());
                    updated.is_primary_key = existing.is_primary_key
                        || working
                            .primary_keys
                            .iter()
                            .any(|pk| pk.eq_ignore_ascii_case(cname));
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
                                updated.is_virtual_generated = is_virtual_generated_option(other);
                            }
                            _ => {}
                        }
                    }
                    if updated.is_primary_key {
                        updated.nullable = false;
                    }
                    working.columns[idx] = updated;
                    if !reposition_column(&mut working.columns, idx, column_position) {
                        return false;
                    }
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
