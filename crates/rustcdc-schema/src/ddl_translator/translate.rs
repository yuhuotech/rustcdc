use super::lexer::{
    read_word_at, strip_leading_sql_comments, strip_non_conditional_comments, truncate_chars,
};
use super::partition_rename::{
    strip_rename_table_prefix, translate_rename_table, try_translate_partition_ddl,
};
use super::preprocess::preprocess_mysql_alter_ddl_plan;
use super::sql_ast::{
    apply_default_expr_to_column, escape_ident, escape_ident_for_engine, extract_column_from_def,
    extract_fallback_ddl_target, format_alter_comment, format_mysql_alter_default,
    format_rename_table_sql, format_sqlserver_rename_column_sql, split_object_name,
    unwrap_xsync_bit_expr,
};
use super::{DdlEventKind, TranslatedDdlOp};
use crate::ddl_builder::format_clickhouse_column_type;
use crate::mapper::map_column_type;
use crate::naming::{apply_case, resolve_target_names};
use crate::types::ColumnSchema;
use sqlparser::ast::{AlterColumnOperation, AlterTableOperation, ColumnOption, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;
use rustcdc_protocol::{
    CaseStrategy, DdlAction, DdlPolicyConfig, EngineType, RealtimeTargetConfig,
};

/// Translates a MySQL Binlog DDL statement into zero or more target-engine DDL operations,
/// strictly honoring the WeData `DdlPolicyConfig` and handling gh-ost cutover swaps.
#[allow(clippy::too_many_arguments)]
pub fn translate_mysql_ddl(
    sql: &str,
    default_source_db: &str,
    target_db: &str,
    target_table: &str,
    target_engine: EngineType,
    case_strategy: CaseStrategy,
    policy: &DdlPolicyConfig,
    timestamp_precision_override: Option<u8>,
) -> Vec<TranslatedDdlOp> {
    translate_mysql_ddl_with_context(
        sql,
        default_source_db,
        target_db,
        target_table,
        target_engine,
        case_strategy,
        policy,
        timestamp_precision_override,
        None,
        &[],
    )
}

/// Full-context translator supporting per-table target naming (`target_cfg`) for multi-table DDL
/// / `RENAME TABLE` and primary-key awareness (`key_columns`) for `MODIFY`/`CHANGE COLUMN`.
#[allow(clippy::too_many_arguments)]
pub fn translate_mysql_ddl_with_context(
    sql: &str,
    default_source_db: &str,
    target_db: &str,
    target_table: &str,
    target_engine: EngineType,
    case_strategy: CaseStrategy,
    policy: &DdlPolicyConfig,
    timestamp_precision_override: Option<u8>,
    target_cfg: Option<&RealtimeTargetConfig>,
    key_columns: &[String],
) -> Vec<TranslatedDdlOp> {
    let trimmed = strip_leading_sql_comments(sql);
    if trimmed.is_empty() {
        return Vec::new();
    }
    let comment_stripped = strip_non_conditional_comments(trimmed);
    let uncommented = comment_stripped.trim();
    if uncommented.is_empty() {
        return Vec::new();
    }

    // Handle MySQL `RENAME TABLE a TO b, c TO d` directly (supports mid-statement comments, newlines, multi-pair)
    if let Some(rename_body) = strip_rename_table_prefix(uncommented) {
        return translate_rename_table(
            rename_body,
            default_source_db,
            target_db,
            target_engine,
            case_strategy,
            policy,
            target_cfg,
        );
    }

    // Preprocess ALTER TABLE (strip online DDL, COLLATE/CHARSET/ZEROFILL, benign index/FK/table
    // option clauses; expand parenthesized ADD COLUMN; separate partition clauses from column clauses).
    let plan = preprocess_mysql_alter_ddl_plan(uncommented, default_source_db);

    if let Some((sdb, stbl)) = plan.benign_noop_target {
        return vec![TranslatedDdlOp {
            kind: DdlEventKind::Other,
            source_db: sdb,
            source_table: stbl,
            new_source_table: None,
            action: DdlAction::Ignore,
            target_sql: None,
            description: format!("Ignored benign no-op ALTER TABLE: {}", truncate_chars(trimmed, 120)),
        }];
    }

    let mut out = Vec::new();
    for part_sql in &plan.partition_sqls {
        if let Some(part_ops) = try_translate_partition_ddl(
            part_sql,
            default_source_db,
            target_db,
            target_table,
            target_engine,
            case_strategy,
            policy,
            target_cfg,
        ) {
            out.extend(part_ops);
        } else {
            let (fallback_db, fallback_tbl) =
                extract_fallback_ddl_target(part_sql, default_source_db)
                    .unwrap_or_else(|| (default_source_db.to_string(), target_table.to_string()));
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::UnparsedAlter,
                source_db: fallback_db,
                source_table: fallback_tbl,
                new_source_table: None,
                action: policy.modify_column_type,
                target_sql: None,
                description: format!("Unparsed partition DDL: {}", truncate_chars(part_sql, 120)),
            });
        }
    }

    let Some(cleaned) = plan.sql else {
        return out;
    };

    // Standalone partition DDL fallback (in case `sql` was not split as ALTER header)
    if out.is_empty() {
        if let Some(part_ops) = try_translate_partition_ddl(
            &cleaned,
            default_source_db,
            target_db,
            target_table,
            target_engine,
            case_strategy,
            policy,
            target_cfg,
        ) {
            return part_ops;
        }
    }

    let dialect = MySqlDialect {};
    let Ok(stmts) = Parser::parse_sql(&dialect, &cleaned) else {
        let extracted_target = extract_fallback_ddl_target(uncommented, default_source_db);
        let first_word = read_word_at(&cleaned, 0);
        // When `CREATE TABLE` fails `sqlparser` (e.g. `DECIMAL(10,2) UNSIGNED`, `PARTITION BY ...`),
        // still emit `CreateTable` when the target table name is parsed cleanly so newly created
        // tables matching `database_rules` are never silently dropped.
        let is_fallback_create_table = extracted_target.is_some()
            && first_word.is_some_and(|(w, next)| {
                w.eq_ignore_ascii_case("CREATE")
                    && read_word_at(&cleaned, next)
                        .is_some_and(|(w2, _)| w2.eq_ignore_ascii_case("TABLE"))
            });
        let (fallback_db, fallback_tbl) = extracted_target
            .unwrap_or_else(|| (default_source_db.to_string(), target_table.to_string()));
        if is_fallback_create_table {
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::CreateTable,
                source_db: fallback_db,
                source_table: fallback_tbl,
                new_source_table: None,
                action: policy.create_table,
                target_sql: None,
                description: "Create table detected from binlog (fallback parser)".to_string(),
            });
            return out;
        }
        // Mark unparsed ALTER TABLE with `UnparsedAlter` so the runtime engine NEVER silently
        // reports it as `applied` while leaving source column ordinals drifted.
        let is_schema_mutating =
            first_word.is_some_and(|(w, _)| w.eq_ignore_ascii_case("ALTER"));
        out.push(TranslatedDdlOp {
            kind: if is_schema_mutating {
                DdlEventKind::UnparsedAlter
            } else {
                DdlEventKind::Other
            },
            source_db: fallback_db,
            source_table: fallback_tbl,
            new_source_table: None,
            action: if is_schema_mutating {
                policy.modify_column_type
            } else {
                DdlAction::Ignore
            },
            target_sql: None,
            description: format!("Unparsed DDL: {}", truncate_chars(trimmed, 120)),
        });
        return out;
    };

    let resolve_pair = |sdb: &str, stbl: &str| -> (String, String) {
        if let Some(cfg) = target_cfg {
            resolve_target_names(sdb, stbl, cfg)
        } else if !target_table.is_empty() {
            (target_db.to_string(), target_table.to_string())
        } else {
            (
                target_db.to_string(),
                apply_case(stbl, case_strategy),
            )
        }
    };

    for stmt in stmts {
        match stmt {
            Statement::CreateTable(ct) => {
                let (sdb, stbl) = split_object_name(&ct.name, default_source_db);
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::CreateTable,
                    source_db: sdb,
                    source_table: stbl,
                    new_source_table: None,
                    action: policy.create_table,
                    // Actual target CREATE TABLE is generated by schema introspection + ddl_builder
                    target_sql: None,
                    description: "Create table detected from binlog".to_string(),
                });
            }
            Statement::Drop {
                object_type: sqlparser::ast::ObjectType::Table,
                names,
                ..
            } => {
                for name in names {
                    let (sdb, stbl) = split_object_name(&name, default_source_db);
                    let (tdb, ttbl) = resolve_pair(&sdb, &stbl);
                    let target_sql = if policy.drop_table == DdlAction::AutoApply
                        && target_engine.is_relational_sql()
                    {
                        Some(format!(
                            "DROP TABLE IF EXISTS {}.{}",
                            escape_ident_for_engine(&tdb, target_engine),
                            escape_ident_for_engine(&ttbl, target_engine)
                        ))
                    } else {
                        None
                    };
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::DropTable,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: policy.drop_table,
                        target_sql,
                        description: "Drop table".to_string(),
                    });
                }
            }
            Statement::Truncate { table_names, .. } => {
                for t in table_names {
                    let (sdb, stbl) = split_object_name(&t.name, default_source_db);
                    let (tdb, ttbl) = resolve_pair(&sdb, &stbl);
                    let target_sql = if policy.truncate_table == DdlAction::AutoApply
                        && target_engine.is_relational_sql()
                    {
                        Some(format!(
                            "TRUNCATE TABLE {}.{}",
                            escape_ident_for_engine(&tdb, target_engine),
                            escape_ident_for_engine(&ttbl, target_engine)
                        ))
                    } else {
                        None
                    };
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::TruncateTable,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: policy.truncate_table,
                        target_sql,
                        description: "Truncate table".to_string(),
                    });
                }
            }
            Statement::AlterTable {
                name, operations, ..
            } => {
                let (sdb, stbl) = split_object_name(&name, default_source_db);
                let (tdb, ttbl) = resolve_pair(&sdb, &stbl);
                for op in operations {
                    translate_alter_op(
                        &sdb,
                        &stbl,
                        &tdb,
                        &ttbl,
                        target_engine,
                        case_strategy,
                        policy,
                        timestamp_precision_override,
                        target_cfg,
                        key_columns,
                        op,
                        &mut out,
                    );
                }
            }
            _ => {}
        }
    }
    out
}
#[allow(clippy::too_many_arguments)]
fn translate_alter_op(
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    target_engine: EngineType,
    case_strategy: CaseStrategy,
    policy: &DdlPolicyConfig,
    ts_prec_override: Option<u8>,
    target_cfg: Option<&RealtimeTargetConfig>,
    key_columns: &[String],
    op: AlterTableOperation,
    out: &mut Vec<TranslatedDdlOp>,
) {
    let target_fq = format!(
        "{}.{}",
        escape_ident_for_engine(target_db, target_engine),
        escape_ident_for_engine(target_table, target_engine)
    );
    match op {
        AlterTableOperation::AddColumn { column_def, .. } => {
            let (col, default_is_sql_null) = extract_column_from_def(&column_def);
            let mapped = map_column_type(
                EngineType::Mysql,
                target_engine,
                &col,
                false,
                ts_prec_override,
            );
            let tcol = apply_case(&col.name, case_strategy);
            let target_sql = if policy.add_column == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                match target_engine {
                    EngineType::Postgres | EngineType::Kingbase | EngineType::Snowflake => {
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            mapped.sql_type
                        ))
                    }
                    EngineType::Sqlserver => Some(format!(
                        "ALTER TABLE {} ADD {} {} NULL;",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped.sql_type
                    )),
                    EngineType::Clickhouse => {
                        let ch_ty = format_clickhouse_column_type(&mapped.sql_type, col.nullable, false);
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            ch_ty
                        ))
                    }
                    EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => {
                        // Doris ADD COLUMN requires NULL or a default value; force NULL for safety on existing rows.
                        // MySQL/OceanBase preserve NOT NULL + DEFAULT so non-empty tables under strict mode succeed.
                        let (null_clause, def_clause) = match target_engine {
                            EngineType::Doris => ("NULL", String::new()),
                            EngineType::Mysql | EngineType::Oceanbase => {
                                let nc = if col.nullable || col.is_generated {
                                    "NULL"
                                } else {
                                    "NOT NULL"
                                };
                                let dc = if policy.sync_default_value == DdlAction::AutoApply {
                                    format_mysql_alter_default(
                                        &col,
                                        default_is_sql_null,
                                        &mapped.sql_type,
                                    )
                                } else {
                                    String::new()
                                };
                                (nc, dc)
                            }
                            _ => ("NULL", String::new()),
                        };
                        let cmt = format_alter_comment(col.comment.as_deref(), target_engine);
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN {} {} {}{}{}",
                            target_fq,
                            escape_ident(&tcol),
                            mapped.sql_type,
                            null_clause,
                            def_clause,
                            cmt
                        ))
                    }
                    _ => None,
                }
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::AddColumn,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: policy.add_column,
                target_sql,
                description: format!("Add column {} ({})", col.name, mapped.sql_type),
            });
        }
        AlterTableOperation::DropColumn { column_name, .. } => {
            let tcol = apply_case(&column_name.value, case_strategy);
            let target_sql = if policy.drop_column == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                Some(format!(
                    "ALTER TABLE {} DROP COLUMN {}",
                    target_fq,
                    escape_ident_for_engine(&tcol, target_engine)
                ))
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::DropColumn,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: policy.drop_column,
                target_sql,
                description: format!("Drop column {}", tcol),
            });
        }
        AlterTableOperation::RenameColumn {
            old_column_name,
            new_column_name,
        } => {
            let old_c = apply_case(&old_column_name.value, case_strategy);
            let new_c = apply_case(&new_column_name.value, case_strategy);
            let target_sql = if policy.rename_column == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                match target_engine {
                    EngineType::Doris => Some(format!(
                        "ALTER TABLE {} RENAME COLUMN {} {}",
                        target_fq,
                        escape_ident(&old_c),
                        escape_ident(&new_c)
                    )),
                    EngineType::Mysql
                    | EngineType::Oceanbase
                    | EngineType::Postgres
                    | EngineType::Kingbase
                    | EngineType::Clickhouse
                    | EngineType::Snowflake => Some(format!(
                        "ALTER TABLE {} RENAME COLUMN {} TO {}",
                        target_fq,
                        escape_ident_for_engine(&old_c, target_engine),
                        escape_ident_for_engine(&new_c, target_engine)
                    )),
                    EngineType::Sqlserver => Some(format_sqlserver_rename_column_sql(
                        target_db,
                        target_table,
                        &old_c,
                        &new_c,
                    )),
                    _ => None,
                }
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::RenameColumn,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: policy.rename_column,
                target_sql,
                description: format!("Rename column {} -> {}", old_c, new_c),
            });
        }
        AlterTableOperation::ChangeColumn {
            old_name,
            new_name,
            data_type,
            options,
            ..
        } => {
            let raw_old = &old_name.value;
            let raw_new = &new_name.value;
            let old_c = apply_case(raw_old, case_strategy);
            let new_c = apply_case(raw_new, case_strategy);
            let mut col = ColumnSchema::from_raw_type(new_c.clone(), data_type.to_string());
            let mut default_is_sql_null = false;
            for o in options {
                match o {
                    ColumnOption::Null => col.nullable = true,
                    ColumnOption::NotNull => col.nullable = false,
                    ColumnOption::Comment(c) => col.comment = Some(c),
                    ColumnOption::Default(expr) => {
                        default_is_sql_null = apply_default_expr_to_column(&mut col, &expr);
                    }
                    _ => {}
                }
            }
            let is_key_col = key_columns
                .iter()
                .any(|k| k.eq_ignore_ascii_case(raw_old) || k.eq_ignore_ascii_case(&old_c));
            let mapped = map_column_type(
                EngineType::Mysql,
                target_engine,
                &col,
                is_key_col,
                ts_prec_override,
            );
            let def_clause = if target_engine.is_mysql_protocol()
                && policy.sync_default_value == DdlAction::AutoApply
            {
                format_mysql_alter_default(&col, default_is_sql_null, &mapped.sql_type)
            } else {
                String::new()
            };
            let cmt = format_alter_comment(col.comment.as_deref(), target_engine);
            let renamed = match target_engine {
                EngineType::Postgres
                | EngineType::Kingbase
                | EngineType::Clickhouse
                | EngineType::Snowflake => old_c != new_c,
                _ => !old_c.eq_ignore_ascii_case(&new_c),
            };
            let mysql_combined_change = target_engine.is_mysql_protocol()
                && renamed
                && policy.rename_column == DdlAction::AutoApply
                && policy.modify_column_type == DdlAction::AutoApply;
            let mut rename_emitted = false;
            if renamed {
                let rename_sql = if policy.rename_column == DdlAction::AutoApply
                    && target_engine.is_relational_sql()
                {
                    match target_engine {
                        EngineType::Doris => Some(format!(
                            "ALTER TABLE {} RENAME COLUMN {} {}",
                            target_fq,
                            escape_ident(&old_c),
                            escape_ident(&new_c)
                        )),
                        EngineType::Mysql | EngineType::Oceanbase => {
                            // CORE-P0-10: Never silently bypass `policy.modify_column_type` via
                            // `CHANGE COLUMN ... <new_type>`. Emit combined CHANGE only when BOTH
                            // rename and modify are AutoApply; emit rename-only `RENAME COLUMN`
                            // when modify is Ignore; emit None (blocked) when modify is ErrorStop.
                            match policy.modify_column_type {
                                DdlAction::AutoApply => Some(format!(
                                    "ALTER TABLE {} CHANGE COLUMN {} {} {} {}{}{}",
                                    target_fq,
                                    escape_ident(&old_c),
                                    escape_ident(&new_c),
                                    mapped.sql_type,
                                    if col.nullable { "NULL" } else { "NOT NULL" },
                                    def_clause,
                                    cmt
                                )),
                                DdlAction::Ignore => Some(format!(
                                    "ALTER TABLE {} RENAME COLUMN {} TO {}",
                                    target_fq,
                                    escape_ident(&old_c),
                                    escape_ident(&new_c)
                                )),
                                DdlAction::ErrorStop => None,
                            }
                        }
                        EngineType::Postgres
                        | EngineType::Kingbase
                        | EngineType::Clickhouse
                        | EngineType::Snowflake => Some(format!(
                            "ALTER TABLE {} RENAME COLUMN {} TO {}",
                            target_fq,
                            escape_ident_for_engine(&old_c, target_engine),
                            escape_ident_for_engine(&new_c, target_engine)
                        )),
                        EngineType::Sqlserver => Some(format_sqlserver_rename_column_sql(
                            target_db,
                            target_table,
                            &old_c,
                            &new_c,
                        )),
                        _ => None,
                    }
                } else {
                    None
                };
                rename_emitted = rename_sql.is_some();
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::RenameColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: policy.rename_column,
                    target_sql: rename_sql,
                    description: format!("Change column rename {} -> {}", old_c, new_c),
                });
            }
            let emit_modify = !mysql_combined_change;
            if emit_modify {
                // When rename was NOT emitted (policy != AutoApply or engine returned None), target column is still `old_c`.
                let target_col = if renamed && !rename_emitted {
                    &old_c
                } else {
                    &new_c
                };
                let key_kw = if target_engine == EngineType::Doris && is_key_col {
                    "KEY "
                } else {
                    ""
                };
                // CONN-P1-3: Doris KEY columns MUST remain NOT NULL (never emit illegal `KEY NULL`).
                let effective_nullable = if target_engine == EngineType::Doris && is_key_col {
                    false
                } else {
                    col.nullable
                };
                let modify_sql = if policy.modify_column_type == DdlAction::AutoApply
                    && target_engine.is_relational_sql()
                {
                    match target_engine {
                        EngineType::Postgres | EngineType::Kingbase => Some(format!(
                            "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                            target_fq,
                            escape_ident_for_engine(target_col, target_engine),
                            mapped.sql_type
                        )),
                        EngineType::Snowflake => Some(format!(
                            "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                            target_fq,
                            escape_ident_for_engine(target_col, target_engine),
                            mapped.sql_type
                        )),
                        EngineType::Sqlserver => Some(format!(
                            "ALTER TABLE {} ALTER COLUMN {} {} {};",
                            target_fq,
                            escape_ident_for_engine(target_col, target_engine),
                            mapped.sql_type,
                            if effective_nullable { "NULL" } else { "NOT NULL" }
                        )),
                        EngineType::Clickhouse => {
                            let ch_ty = format_clickhouse_column_type(
                                &mapped.sql_type,
                                effective_nullable,
                                is_key_col,
                            );
                            Some(format!(
                                "ALTER TABLE {} MODIFY COLUMN {} {}",
                                target_fq,
                                escape_ident_for_engine(target_col, target_engine),
                                ch_ty
                            ))
                        }
                        EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => Some(format!(
                            "ALTER TABLE {} MODIFY COLUMN {} {} {}{}{}{}",
                            target_fq,
                            escape_ident(target_col),
                            mapped.sql_type,
                            key_kw,
                            if effective_nullable { "NULL" } else { "NOT NULL" },
                            def_clause,
                            cmt
                        )),
                        _ => None,
                    }
                } else {
                    None
                };
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: policy.modify_column_type,
                    target_sql: modify_sql,
                    description: format!("Modify column {} -> {}", target_col, mapped.sql_type),
                });
            }
        }
        AlterTableOperation::ModifyColumn {
            col_name,
            data_type,
            options,
            ..
        } => {
            let raw_name = &col_name.value;
            let tcol = apply_case(raw_name, case_strategy);
            let mut col = ColumnSchema::from_raw_type(tcol.clone(), data_type.to_string());
            let mut default_is_sql_null = false;
            for o in options {
                match o {
                    ColumnOption::Null => col.nullable = true,
                    ColumnOption::NotNull => col.nullable = false,
                    ColumnOption::Comment(c) => col.comment = Some(c),
                    ColumnOption::Default(expr) => {
                        default_is_sql_null = apply_default_expr_to_column(&mut col, &expr);
                    }
                    _ => {}
                }
            }
            let is_key_col = key_columns
                .iter()
                .any(|k| k.eq_ignore_ascii_case(raw_name) || k.eq_ignore_ascii_case(&tcol));
            let mapped = map_column_type(
                EngineType::Mysql,
                target_engine,
                &col,
                is_key_col,
                ts_prec_override,
            );
            let def_clause = if target_engine.is_mysql_protocol()
                && policy.sync_default_value == DdlAction::AutoApply
            {
                format_mysql_alter_default(&col, default_is_sql_null, &mapped.sql_type)
            } else {
                String::new()
            };
            let cmt = format_alter_comment(col.comment.as_deref(), target_engine);
            let key_kw = if target_engine == EngineType::Doris && is_key_col {
                "KEY "
            } else {
                ""
            };
            // CONN-P1-3: Doris KEY columns MUST remain NOT NULL (never emit illegal `KEY NULL`).
            let effective_nullable = if target_engine == EngineType::Doris && is_key_col {
                false
            } else {
                col.nullable
            };
            let target_sql = if policy.modify_column_type == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                match target_engine {
                    EngineType::Postgres | EngineType::Kingbase => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped.sql_type
                    )),
                    EngineType::Snowflake => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped.sql_type
                    )),
                    EngineType::Sqlserver => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} {} {};",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped.sql_type,
                        if effective_nullable { "NULL" } else { "NOT NULL" }
                    )),
                    EngineType::Clickhouse => {
                        let ch_ty = format_clickhouse_column_type(
                            &mapped.sql_type,
                            effective_nullable,
                            is_key_col,
                        );
                        Some(format!(
                            "ALTER TABLE {} MODIFY COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            ch_ty
                        ))
                    }
                    EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => Some(format!(
                        "ALTER TABLE {} MODIFY COLUMN {} {} {}{}{}{}",
                        target_fq,
                        escape_ident(&tcol),
                        mapped.sql_type,
                        key_kw,
                        if effective_nullable { "NULL" } else { "NOT NULL" },
                        def_clause,
                        cmt
                    )),
                    _ => None,
                }
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::ModifyColumn,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: policy.modify_column_type,
                target_sql,
                description: format!("Modify column {} -> {}", tcol, mapped.sql_type),
            });
        }
        AlterTableOperation::RenameTable { table_name } => {
            let (ddb, dtbl) = split_object_name(&table_name, source_db);
            let (new_target_db, new_target_tbl) = if let Some(cfg) = target_cfg {
                resolve_target_names(&ddb, &dtbl, cfg)
            } else {
                (target_db.to_string(), apply_case(&dtbl, case_strategy))
            };
            if target_engine == EngineType::Doris
                && !target_db.eq_ignore_ascii_case(&new_target_db)
            {
                let eff_action = if policy.rename_table == DdlAction::Ignore {
                    DdlAction::Ignore
                } else {
                    DdlAction::ErrorStop
                };
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::RenameTable,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: Some((ddb, dtbl)),
                    action: eff_action,
                    target_sql: None,
                    description: format!(
                        "FATAL_POLICY_ERROR: Doris 不支持跨库 RENAME TABLE ({}.{} -> {}.{})",
                        target_db, target_table, new_target_db, new_target_tbl
                    ),
                });
                return;
            }
            let target_sql = if policy.rename_table == DdlAction::AutoApply {
                format_rename_table_sql(
                    target_engine,
                    target_db,
                    target_table,
                    &new_target_db,
                    &new_target_tbl,
                    true,
                )
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::RenameTable,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: Some((ddb, dtbl.clone())),
                action: policy.rename_table,
                target_sql,
                description: format!("Alter rename table to {}", dtbl),
            });
        }
        AlterTableOperation::AlterColumn { column_name, op } => {
            let tcol = apply_case(&column_name.value, case_strategy);
            let target_sql = if policy.sync_default_value == DdlAction::AutoApply
                && target_engine.is_mysql_protocol()
            {
                match op {
                    AlterColumnOperation::SetDefault { value } => {
                        let rendered = unwrap_xsync_bit_expr(&value)
                            .unwrap_or_else(|| value.to_string());
                        Some(format!(
                            "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {}",
                            target_fq,
                            escape_ident(&tcol),
                            rendered
                        ))
                    }
                    AlterColumnOperation::DropDefault => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                        target_fq,
                        escape_ident(&tcol)
                    )),
                    _ => None,
                }
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::AlterDefault,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: policy.sync_default_value,
                target_sql,
                description: format!("Alter column default on {}", tcol),
            });
        }
        _ => {}
    }
}
