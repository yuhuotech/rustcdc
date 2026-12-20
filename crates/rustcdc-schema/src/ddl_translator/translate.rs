use super::lexer::{
    read_word_at, strip_leading_sql_comments, strip_non_conditional_comments, truncate_chars,
};
use super::partition_rename::{
    strip_rename_table_prefix, translate_rename_table, try_translate_partition_ddl,
};
use super::preprocess::preprocess_mysql_alter_ddl_plan;
use super::sql_ast::{
    apply_default_expr_to_column, escape_ident, escape_ident_for_engine, extract_column_from_def,
    extract_fallback_ddl_head, extract_fallback_ddl_target, format_alter_comment,
    format_mysql_alter_default, format_rename_table_sql, format_sqlserver_rename_column_sql,
    is_virtual_generated_option, split_object_name, unwrap_xsync_bit_expr, FallbackDdlHead,
};
use super::{DdlEventKind, TranslatedDdlOp};
use crate::ddl_builder::{
    format_clickhouse_column_type, format_doris_default, validate_sql_type_override,
};
use crate::mapper::{map_column_type, MappedType};
use crate::naming::{apply_case, resolve_target_names};
use crate::types::{parse_sql_type, ColumnSchema, TableSchema};
use sqlparser::ast::{AlterColumnOperation, AlterTableOperation, ColumnOption, Statement};
use sqlparser::dialect::{MySqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use rustcdc_protocol::{
    CaseStrategy, DdlAction, DdlPolicyConfig, EngineType, RealtimeTargetConfig,
    TableMappingOverride,
};

fn find_table_override<'a>(
    target_cfg: Option<&'a RealtimeTargetConfig>,
    source_db: &str,
    source_table: &str,
) -> Option<&'a TableMappingOverride> {
    target_cfg.and_then(|cfg| {
        cfg.table_overrides.iter().find(|o| {
            o.source_db.eq_ignore_ascii_case(source_db)
                && o.source_table.eq_ignore_ascii_case(source_table)
        })
    })
}

fn is_column_excluded(table_ov: Option<&TableMappingOverride>, col_name: &str) -> bool {
    table_ov.is_some_and(|ov| {
        ov.excluded_columns
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(col_name))
    })
}

/// Resolves the mapped target column name for an existing source column when explicit
/// `field_mappings` are configured (`table_overrides.field_mappings` taking precedence over
/// single-table `target_cfg.field_mappings`). Returns `None` when explicit mappings are active
/// and the source column is not mapped to any target column (so ALTER/DROP on unmapped source
/// columns is safely ignored instead of failing with `Unknown column` on target).
fn resolve_mapped_target_column(
    target_cfg: Option<&RealtimeTargetConfig>,
    table_ov: Option<&TableMappingOverride>,
    src_col: &str,
) -> Option<String> {
    let active = table_ov
        .filter(|ov| !ov.field_mappings.is_empty())
        .map(|ov| ov.field_mappings.as_slice())
        .or_else(|| {
            target_cfg
                .filter(|cfg| !cfg.field_mappings.is_empty())
                .map(|cfg| cfg.field_mappings.as_slice())
        });
    let Some(mappings) = active else {
        return Some(src_col.to_string());
    };
    mappings
        .iter()
        .find(|m| {
            m.source_column
                .as_deref()
                .is_some_and(|sc| sc.eq_ignore_ascii_case(src_col))
        })
        .map(|m| m.target_column.clone())
}

fn resolve_alter_mapped_type(
    source_engine: EngineType,
    col: &ColumnSchema,
    is_key_col: bool,
    target_engine: EngineType,
    ts_prec_override: Option<u8>,
    table_ov: Option<&TableMappingOverride>,
    col_names: &[&str],
) -> Result<(MappedType, bool), String> {
    if let Some(ov) = table_ov {
        for cand in col_names {
            if let Some((_, raw_ty)) = ov
                .column_type_overrides
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(cand))
            {
                let trimmed = raw_ty.trim();
                if !trimmed.is_empty() {
                    let ov_type = validate_sql_type_override(trimmed)?;
                    if target_engine == EngineType::Doris {
                        let ov_parsed = parse_sql_type(&ov_type);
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
                        let is_float =
                            matches!(ov_parsed.base_type.as_str(), "float" | "double");
                        return Ok((
                            MappedType {
                                sql_type: ov_type,
                                doris_key_eligible: !non_default_type && !is_float,
                                doris_default_eligible: !non_default_type,
                            },
                            true,
                        ));
                    }
                    return Ok((
                        MappedType {
                            sql_type: ov_type,
                            doris_key_eligible: true,
                            doris_default_eligible: true,
                        },
                        true,
                    ));
                }
            }
        }
    }
    Ok((
        map_column_type(
            source_engine,
            target_engine,
            col,
            is_key_col,
            ts_prec_override,
        ),
        false,
    ))
}

fn doris_int_rank(base: &str) -> Option<u8> {
    match base {
        "tinyint" => Some(1),
        "smallint" => Some(2),
        "int" | "integer" => Some(3),
        "bigint" => Some(4),
        "largeint" => Some(5),
        _ => None,
    }
}

/// Prevents illegal Doris type narrowing on `MODIFY`/`CHANGE COLUMN` (e.g. shortening `VARCHAR`,
/// `STRING -> VARCHAR`, `VARCHAR -> CHAR`, narrowing integers/`DOUBLE`/`DATETIME`/`DECIMALV3`).
/// Keeping the wider existing Doris type is lossless for all incoming source rows.
fn widen_only_doris_modify_type(
    existing: &ColumnSchema,
    mapped: MappedType,
    has_explicit_override: bool,
) -> MappedType {
    if has_explicit_override {
        return mapped;
    }
    let old_p = parse_sql_type(&existing.raw_column_type);
    let new_p = parse_sql_type(&mapped.sql_type);
    let old_b = old_p.base_type.as_str();
    let new_b = new_p.base_type.as_str();

    if matches!(old_b, "string" | "text")
        && matches!(new_b, "varchar" | "char" | "string" | "text")
    {
        return MappedType {
            sql_type: "STRING".to_string(),
            doris_key_eligible: false,
            doris_default_eligible: false,
        };
    }
    if old_b == "varchar" && matches!(new_b, "varchar" | "char") {
        let old_len = old_p.args.first().copied().unwrap_or(0);
        let new_len = new_p.args.first().copied().unwrap_or(0);
        if new_b == "char" || (old_len > 0 && new_len > 0 && new_len < old_len) {
            let kept = old_len.max(new_len).max(1);
            return MappedType {
                sql_type: format!("VARCHAR({})", kept),
                doris_key_eligible: true,
                doris_default_eligible: true,
            };
        }
    }
    if old_b == "char" && new_b == "char" {
        let old_len = old_p.args.first().copied().unwrap_or(0);
        let new_len = new_p.args.first().copied().unwrap_or(0);
        if old_len > 0 && new_len > 0 && new_len < old_len {
            return MappedType {
                sql_type: format!("CHAR({})", old_len),
                doris_key_eligible: true,
                doris_default_eligible: true,
            };
        }
    }
    if old_b == "char" && new_b == "varchar" {
        let old_len = old_p.args.first().copied().unwrap_or(0);
        let new_len = new_p.args.first().copied().unwrap_or(0);
        if old_len > 0 && new_len > 0 && new_len < old_len {
            return MappedType {
                sql_type: format!("VARCHAR({})", old_len),
                doris_key_eligible: true,
                doris_default_eligible: true,
            };
        }
    }
    if let (Some(old_r), Some(new_r)) = (doris_int_rank(old_b), doris_int_rank(new_b)) {
        if new_r < old_r {
            let kept = match old_r {
                1 => "TINYINT",
                2 => "SMALLINT",
                3 => "INT",
                4 => "BIGINT",
                _ => "LARGEINT",
            };
            return MappedType {
                sql_type: kept.to_string(),
                doris_key_eligible: true,
                doris_default_eligible: true,
            };
        }
    }
    if old_b == "double" && new_b == "float" {
        return MappedType {
            sql_type: "DOUBLE".to_string(),
            doris_key_eligible: false,
            doris_default_eligible: true,
        };
    }
    if matches!(old_b, "datetime" | "datetimev2") && matches!(new_b, "date" | "datev2") {
        let old_fsp = old_p.args.first().copied().unwrap_or(0).min(6);
        return MappedType {
            sql_type: if old_fsp > 0 {
                format!("DATETIME({})", old_fsp)
            } else {
                "DATETIME".to_string()
            },
            doris_key_eligible: true,
            doris_default_eligible: true,
        };
    }
    if matches!(old_b, "datetime" | "datetimev2") && matches!(new_b, "datetime" | "datetimev2") {
        let old_fsp = old_p.args.first().copied().unwrap_or(0).min(6);
        let new_fsp = new_p.args.first().copied().unwrap_or(0).min(6);
        if new_fsp < old_fsp {
            return MappedType {
                sql_type: if old_fsp > 0 {
                    format!("DATETIME({})", old_fsp)
                } else {
                    "DATETIME".to_string()
                },
                doris_key_eligible: true,
                doris_default_eligible: true,
            };
        }
    }
    if matches!(old_b, "decimal" | "decimalv2" | "decimalv3")
        && matches!(new_b, "decimal" | "decimalv2" | "decimalv3")
    {
        let old_pr = old_p.args.first().copied().unwrap_or(10);
        let old_sc = old_p.args.get(1).copied().unwrap_or(0);
        let new_pr = new_p.args.first().copied().unwrap_or(10);
        let new_sc = new_p.args.get(1).copied().unwrap_or(0);
        let old_int = old_pr.saturating_sub(old_sc);
        let new_int = new_pr.saturating_sub(new_sc);
        if new_int < old_int || new_sc < old_sc {
            let sup_int = old_int.max(new_int);
            let sup_sc = old_sc.max(new_sc);
            let sup_pr = sup_int.saturating_add(sup_sc);
            if sup_pr <= crate::mapper::DORIS_DECIMAL_MAX_PRECISION as u64 {
                return MappedType {
                    sql_type: format!("DECIMALV3({}, {})", sup_pr, sup_sc),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                };
            }
        }
    }
    mapped
}

/// Resolves the `DEFAULT` clause for a Doris `MODIFY`/`CHANGE COLUMN` statement.
/// Apache Doris forbids changing an existing column's default value via `MODIFY COLUMN`
/// (`Can not change default value`), so when live `existing_col` metadata is available we MUST
/// emit Doris's existing default (or omit `DEFAULT` when Doris has none) instead of MySQL's new default.
#[allow(clippy::too_many_arguments)]
fn resolve_doris_modify_default(
    existing_col: Option<&ColumnSchema>,
    src_col: &ColumnSchema,
    mapped: &MappedType,
    effective_nullable: bool,
    default_is_sql_null: bool,
    sync_default_value: DdlAction,
    source_engine: EngineType,
) -> String {
    if !mapped.doris_default_eligible || src_col.is_generated {
        return String::new();
    }
    if let Some(existing) = existing_col {
        let Some(raw_def) = existing.default_value.as_deref() else {
            return String::new();
        };
        if raw_def.trim().eq_ignore_ascii_case("NULL") {
            return String::new();
        }
        return format_doris_default(existing, mapped, effective_nullable, true, EngineType::Doris);
    }
    if sync_default_value != DdlAction::AutoApply {
        return String::new();
    }
    if default_is_sql_null {
        if effective_nullable {
            " DEFAULT NULL".to_string()
        } else {
            String::new()
        }
    } else {
        format_doris_default(src_col, mapped, effective_nullable, true, source_engine)
    }
}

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
    translate_mysql_ddl_with_target_schema(
        sql,
        default_source_db,
        target_db,
        target_table,
        target_engine,
        case_strategy,
        policy,
        timestamp_precision_override,
        target_cfg,
        key_columns,
        None,
    )
}

/// Full-context translator that additionally inspects the live `target_schema` (when available)
/// so Doris `MODIFY`/`CHANGE COLUMN` preserves `NULL` on existing nullable columns, widens types
/// monotonically, and keeps existing Doris defaults instead of emitting illegal DDL.
#[allow(clippy::too_many_arguments)]
pub fn translate_mysql_ddl_with_target_schema(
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
    target_schema: Option<&TableSchema>,
) -> Vec<TranslatedDdlOp> {
    translate_ddl_with_source_engine(
        EngineType::Mysql,
        sql,
        default_source_db,
        target_db,
        target_table,
        target_engine,
        case_strategy,
        policy,
        timestamp_precision_override,
        target_cfg,
        key_columns,
        target_schema,
    )
}

/// Full-context relational DDL translator supporting both MySQL and RustSQL (SQLite dialect) sources.
#[allow(clippy::too_many_arguments)]
pub fn translate_ddl_with_source_engine(
    source_engine: EngineType,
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
    target_schema: Option<&TableSchema>,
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

    let mut out = Vec::new();
    let cleaned = if source_engine == EngineType::Rustsql {
        uncommented.to_string()
    } else {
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

        let Some(c) = plan.sql else {
            return out;
        };

        // Standalone partition DDL fallback (in case `sql` was not split as ALTER header)
        if out.is_empty() {
            if let Some(part_ops) = try_translate_partition_ddl(
                &c,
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
        c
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

    let parse_res = if source_engine == EngineType::Rustsql {
        Parser::parse_sql(&SQLiteDialect {}, &cleaned)
    } else {
        Parser::parse_sql(&MySqlDialect {}, &cleaned)
    };
    let Ok(stmts) = parse_res else {
        if let Some((head, sdb, stbl)) = extract_fallback_ddl_head(uncommented, default_source_db) {
            match head {
                FallbackDdlHead::CreateTable { temporary: true } => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::Other,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: DdlAction::Ignore,
                        target_sql: None,
                        description: "Ignored CREATE TEMPORARY TABLE (fallback)".to_string(),
                    });
                    return out;
                }
                FallbackDdlHead::CreateTable { temporary: false } => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::CreateTable,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: policy.create_table,
                        target_sql: None,
                        description: "Create table detected from binlog (fallback parser)".to_string(),
                    });
                    return out;
                }
                FallbackDdlHead::DropTable { temporary: true } => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::Other,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: DdlAction::Ignore,
                        target_sql: None,
                        description: "Ignored DROP TEMPORARY TABLE (fallback)".to_string(),
                    });
                    return out;
                }
                FallbackDdlHead::DropTable { temporary: false } => {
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
                        description: "Drop table (fallback)".to_string(),
                    });
                    return out;
                }
                FallbackDdlHead::TruncateTable => {
                    let (tdb, ttbl) = resolve_pair(&sdb, &stbl);
                    let target_sql = if policy.truncate_table == DdlAction::AutoApply
                        && target_engine.is_relational_sql()
                    {
                        let verb = if target_engine == EngineType::Rustsql {
                            "DELETE FROM"
                        } else {
                            "TRUNCATE TABLE"
                        };
                        Some(format!(
                            "{} {}.{}",
                            verb,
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
                        description: "Truncate table (fallback)".to_string(),
                    });
                    return out;
                }
                FallbackDdlHead::AlterTable => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::UnparsedAlter,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: policy.modify_column_type,
                        target_sql: None,
                        description: format!("Unparsed DDL: {}", truncate_chars(trimmed, 120)),
                    });
                    return out;
                }
            }
        }
        let first_word = read_word_at(&cleaned, 0);
        let (fallback_db, fallback_tbl) = extract_fallback_ddl_target(uncommented, default_source_db)
            .unwrap_or_else(|| (default_source_db.to_string(), target_table.to_string()));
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

    for stmt in stmts {
        match stmt {
            Statement::CreateTable(ct) => {
                let (sdb, stbl) = split_object_name(&ct.name, default_source_db);
                if ct.temporary {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::Other,
                        source_db: sdb,
                        source_table: stbl,
                        new_source_table: None,
                        action: DdlAction::Ignore,
                        target_sql: None,
                        description: "Ignored CREATE TEMPORARY TABLE".to_string(),
                    });
                    continue;
                }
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
                temporary,
                names,
                ..
            } => {
                for name in names {
                    let (sdb, stbl) = split_object_name(&name, default_source_db);
                    if temporary {
                        out.push(TranslatedDdlOp {
                            kind: DdlEventKind::Other,
                            source_db: sdb,
                            source_table: stbl,
                            new_source_table: None,
                            action: DdlAction::Ignore,
                            target_sql: None,
                            description: "Ignored DROP TEMPORARY TABLE".to_string(),
                        });
                        continue;
                    }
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
                        let verb = if target_engine == EngineType::Rustsql {
                            "DELETE FROM"
                        } else {
                            "TRUNCATE TABLE"
                        };
                        Some(format!(
                            "{} {}.{}",
                            verb,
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
                        source_engine,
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
                        target_schema,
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
    source_engine: EngineType,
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
    target_schema: Option<&TableSchema>,
    op: AlterTableOperation,
    out: &mut Vec<TranslatedDdlOp>,
) {
    let table_ov = find_table_override(target_cfg, source_db, source_table);
    let target_fq = format!(
        "{}.{}",
        escape_ident_for_engine(target_db, target_engine),
        escape_ident_for_engine(target_table, target_engine)
    );
    match op {
        AlterTableOperation::AddColumn { column_def, .. } => {
            let (col, default_is_sql_null) = extract_column_from_def(&column_def);
            if is_column_excluded(table_ov, &col.name) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::AddColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored add of excluded column {}", col.name),
                });
                return;
            }
            let tcol = apply_case(&col.name, case_strategy);
            let (mapped, _) = match resolve_alter_mapped_type(
                source_engine,
                &col,
                false,
                target_engine,
                ts_prec_override,
                table_ov,
                &[col.name.as_str(), tcol.as_str()],
            ) {
                Ok(m) => m,
                Err(e) => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::AddColumn,
                        source_db: source_db.to_string(),
                        source_table: source_table.to_string(),
                        new_source_table: None,
                        action: DdlAction::ErrorStop,
                        target_sql: None,
                        description: format!("FATAL_POLICY_ERROR: invalid column_type_override: {}", e),
                    });
                    return;
                }
            };
            let mapped_sql_type = &mapped.sql_type;
            let target_sql = if policy.add_column == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                match target_engine {
                    EngineType::Postgres
                    | EngineType::Kingbase
                    | EngineType::Snowflake
                    | EngineType::Rustsql => {
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            mapped_sql_type
                        ))
                    }
                    EngineType::Sqlserver => Some(format!(
                        "ALTER TABLE {} ADD {} {} NULL;",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped_sql_type
                    )),
                    EngineType::Clickhouse => {
                        let ch_ty = format_clickhouse_column_type(mapped_sql_type, col.nullable, false);
                        Some(format!(
                            "ALTER TABLE {} ADD COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            ch_ty
                        ))
                    }
                    EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => {
                        // Doris ADD COLUMN requires NULL or a valid default value: preserve NOT NULL
                        // + DEFAULT when sync_default_value=AutoApply, mapped type supports defaults,
                        // column is non-generated, and a valid non-NULL default exists; otherwise degrade to NULL.
                        // MySQL/OceanBase preserve NOT NULL only when a DEFAULT/auto_increment/PK is present;
                        // relax bare `NOT NULL` without DEFAULT to `NULL` so non-empty strict-mode tables succeed.
                        let (null_clause, def_clause) = match target_engine {
                            EngineType::Doris => {
                                if col.is_generated {
                                    ("NULL", String::new())
                                } else if policy.sync_default_value == DdlAction::AutoApply
                                    && mapped.doris_default_eligible
                                {
                                    if default_is_sql_null {
                                        ("NULL", " DEFAULT NULL".to_string())
                                    } else {
                                        let non_null_def = format_doris_default(
                                            &col,
                                            &mapped,
                                            false,
                                            true,
                                            source_engine,
                                        );
                                        if !col.nullable && !non_null_def.is_empty() {
                                            ("NOT NULL", non_null_def)
                                        } else {
                                            (
                                                "NULL",
                                                format_doris_default(
                                                    &col,
                                                    &mapped,
                                                    true,
                                                    true,
                                                    source_engine,
                                                ),
                                            )
                                        }
                                    }
                                } else {
                                    ("NULL", String::new())
                                }
                            }
                            EngineType::Mysql | EngineType::Oceanbase => {
                                let dc = if policy.sync_default_value == DdlAction::AutoApply
                                    && !col.is_generated
                                {
                                    format_mysql_alter_default(
                                        &col,
                                        default_is_sql_null,
                                        mapped_sql_type,
                                        source_engine,
                                    )
                                } else {
                                    String::new()
                                };
                                let nc = if col.nullable
                                    || col.is_generated
                                    || (dc.is_empty() && !col.auto_increment && !col.is_primary_key)
                                {
                                    "NULL"
                                } else {
                                    "NOT NULL"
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
                            mapped_sql_type,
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
                description: format!("Add column {} ({})", col.name, mapped_sql_type),
            });
        }
        AlterTableOperation::DropColumn { column_name, .. } => {
            let raw_col = &column_name.value;
            if is_column_excluded(table_ov, raw_col) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::DropColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored drop of excluded column {}", raw_col),
                });
                return;
            }
            let Some(mapped_col) = resolve_mapped_target_column(target_cfg, table_ov, raw_col)
            else {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::DropColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored drop of unmapped source column {}", raw_col),
                });
                return;
            };
            let tcol = apply_case(&mapped_col, case_strategy);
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
            let raw_old = &old_column_name.value;
            let raw_new = &new_column_name.value;
            if is_column_excluded(table_ov, raw_old) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::RenameColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored rename of excluded column {}", raw_old),
                });
                return;
            }
            let Some(mapped_old) = resolve_mapped_target_column(target_cfg, table_ov, raw_old)
            else {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::RenameColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!(
                        "Ignored rename of unmapped source column {} -> {}",
                        raw_old, raw_new
                    ),
                });
                return;
            };
            let old_c = apply_case(&mapped_old, case_strategy);
            let new_c = apply_case(raw_new, case_strategy);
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
                    | EngineType::Snowflake
                    | EngineType::Rustsql => Some(format!(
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
            if is_column_excluded(table_ov, raw_old) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored change of excluded column {}", raw_old),
                });
                return;
            }
            let Some(mapped_old) = resolve_mapped_target_column(target_cfg, table_ov, raw_old)
            else {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!(
                        "Ignored change of unmapped source column {} -> {}",
                        raw_old, raw_new
                    ),
                });
                return;
            };
            let old_c = apply_case(&mapped_old, case_strategy);
            let new_c = if raw_old.eq_ignore_ascii_case(raw_new)
                && !mapped_old.eq_ignore_ascii_case(raw_old)
            {
                // Preserve explicit field_mapping target name when source column wasn't renamed.
                old_c.clone()
            } else {
                apply_case(raw_new, case_strategy)
            };
            let mut col = ColumnSchema::from_raw_type(new_c.clone(), data_type.to_string());
            let mut default_is_sql_null = false;
            let mut on_update_expr: Option<String> = None;
            for o in options {
                match o {
                    ColumnOption::Null => col.nullable = true,
                    ColumnOption::NotNull => col.nullable = false,
                    ColumnOption::Comment(c) => col.comment = Some(c),
                    ColumnOption::Default(expr) => {
                        default_is_sql_null = apply_default_expr_to_column(&mut col, &expr);
                    }
                    ColumnOption::OnUpdate(expr) => {
                        on_update_expr = Some(expr.to_string());
                    }
                    ColumnOption::DialectSpecific(tokens)
                        if tokens
                            .iter()
                            .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) =>
                    {
                        col.auto_increment = true;
                    }
                    other @ ColumnOption::Generated {
                        generation_expr: Some(_),
                        ..
                    } => {
                        col.is_generated = true;
                        col.is_virtual_generated = is_virtual_generated_option(&other);
                    }
                    _ => {}
                }
            }
            if let Some(ref upd) = on_update_expr {
                if let Some(ref cur_def) = col.default_value {
                    if !cur_def.to_ascii_uppercase().contains("ON UPDATE") {
                        col.default_value = Some(format!("{} ON UPDATE {}", cur_def, upd));
                    }
                }
            }
            let existing_target_col = target_schema.and_then(|ts| {
                ts.column(&old_c)
                    .or_else(|| ts.column(&new_c))
                    .or_else(|| ts.column(raw_old))
            });
            let is_unique_key_col = key_columns
                .iter()
                .any(|k| k.eq_ignore_ascii_case(raw_old) || k.eq_ignore_ascii_case(&old_c));
            let is_doris_key_col =
                is_unique_key_col || existing_target_col.is_some_and(|c| c.is_doris_key);
            let (raw_mapped, has_override) = match resolve_alter_mapped_type(
                source_engine,
                &col,
                is_doris_key_col,
                target_engine,
                ts_prec_override,
                table_ov,
                &[raw_new.as_str(), new_c.as_str(), raw_old.as_str(), old_c.as_str()],
            ) {
                Ok(m) => m,
                Err(e) => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::ModifyColumn,
                        source_db: source_db.to_string(),
                        source_table: source_table.to_string(),
                        new_source_table: None,
                        action: DdlAction::ErrorStop,
                        target_sql: None,
                        description: format!("FATAL_POLICY_ERROR: invalid column_type_override: {}", e),
                    });
                    return;
                }
            };
            let mapped = if target_engine == EngineType::Doris {
                if let Some(existing) = existing_target_col {
                    widen_only_doris_modify_type(existing, raw_mapped, has_override)
                } else {
                    raw_mapped
                }
            } else {
                raw_mapped
            };
            let mapped_sql_type = &mapped.sql_type;
            let target_already_nullable = target_engine == EngineType::Doris
                && existing_target_col.is_some_and(|c| c.nullable);
            // Doris UNIQUE KEY columns MUST remain NOT NULL; generated columns degrade to NULL.
            // Doris forbids changing an existing nullable column (including nullable DUPLICATE KEY
            // columns) to NOT NULL via MODIFY COLUMN; preserve NULL.
            let effective_nullable = if target_engine == EngineType::Doris && is_unique_key_col {
                false
            } else if col.is_generated || target_already_nullable {
                true
            } else {
                col.nullable
            };
            let mut def_clause = match target_engine {
                EngineType::Mysql | EngineType::Oceanbase
                    if policy.sync_default_value == DdlAction::AutoApply && !col.is_generated =>
                {
                    format_mysql_alter_default(
                        &col,
                        default_is_sql_null,
                        mapped_sql_type,
                        source_engine,
                    )
                }
                EngineType::Doris => resolve_doris_modify_default(
                    existing_target_col,
                    &col,
                    &mapped,
                    effective_nullable,
                    default_is_sql_null,
                    policy.sync_default_value,
                    source_engine,
                ),
                _ => String::new(),
            };
            if target_engine.is_mysql_protocol()
                && !col.is_generated
                && on_update_expr.is_some()
                && !def_clause.to_ascii_uppercase().contains("ON UPDATE")
            {
                let target_parsed = crate::types::parse_sql_type(mapped_sql_type);
                if matches!(target_parsed.base_type.as_str(), "datetime" | "timestamp") {
                    let fsp = target_parsed.args.first().copied().unwrap_or(0).min(6);
                    let ts_expr = if fsp > 0 {
                        format!("CURRENT_TIMESTAMP({})", fsp)
                    } else {
                        "CURRENT_TIMESTAMP".to_string()
                    };
                    def_clause.push_str(&format!(" ON UPDATE {}", ts_expr));
                }
            }
            let auto_inc_clause = if target_engine.is_mysql_protocol() && col.auto_increment {
                " AUTO_INCREMENT"
            } else {
                ""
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
                    && policy.modify_column_type != DdlAction::ErrorStop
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
                            match policy.modify_column_type {
                                DdlAction::AutoApply => Some(format!(
                                    "ALTER TABLE {} CHANGE COLUMN {} {} {} {}{}{}{}",
                                    target_fq,
                                    escape_ident(&old_c),
                                    escape_ident(&new_c),
                                    mapped_sql_type,
                                    if effective_nullable { "NULL" } else { "NOT NULL" },
                                    def_clause,
                                    auto_inc_clause,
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
                        | EngineType::Snowflake
                        | EngineType::Rustsql => Some(format!(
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
                let target_col = if renamed && !rename_emitted {
                    &old_c
                } else {
                    &new_c
                };
                let key_kw = if target_engine == EngineType::Doris && is_doris_key_col {
                    "KEY "
                } else {
                    ""
                };
                let (modify_action, modify_sql, modify_desc) =
                    if target_engine == EngineType::Rustsql {
                        match policy.modify_column_type {
                            DdlAction::Ignore => (
                                DdlAction::Ignore,
                                None,
                                format!(
                                    "Ignored RustSQL column type change {} -> {}",
                                    target_col, mapped_sql_type
                                ),
                            ),
                            DdlAction::AutoApply | DdlAction::ErrorStop => (
                                DdlAction::ErrorStop,
                                None,
                                format!(
                                    "FATAL_POLICY_ERROR: RustSQL (SQLite) 不支持原地修改列类型 ({} -> {})，请配置 modify_column_type=ignore 或手工重建表",
                                    target_col, mapped_sql_type
                                ),
                            ),
                        }
                    } else if policy.modify_column_type == DdlAction::AutoApply
                        && target_engine.is_relational_sql()
                    {
                        let sql = match target_engine {
                            EngineType::Postgres | EngineType::Kingbase => Some(format!(
                                "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                                target_fq,
                                escape_ident_for_engine(target_col, target_engine),
                                mapped_sql_type
                            )),
                            EngineType::Snowflake => Some(format!(
                                "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                                target_fq,
                                escape_ident_for_engine(target_col, target_engine),
                                mapped_sql_type
                            )),
                            EngineType::Sqlserver => Some(format!(
                                "ALTER TABLE {} ALTER COLUMN {} {} {};",
                                target_fq,
                                escape_ident_for_engine(target_col, target_engine),
                                mapped_sql_type,
                                if effective_nullable { "NULL" } else { "NOT NULL" }
                            )),
                            EngineType::Clickhouse => {
                                let ch_ty = format_clickhouse_column_type(
                                    mapped_sql_type,
                                    effective_nullable,
                                    is_unique_key_col,
                                );
                                Some(format!(
                                    "ALTER TABLE {} MODIFY COLUMN {} {}",
                                    target_fq,
                                    escape_ident_for_engine(target_col, target_engine),
                                    ch_ty
                                ))
                            }
                            EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => {
                                Some(format!(
                                    "ALTER TABLE {} MODIFY COLUMN {} {} {}{}{}{}{}",
                                    target_fq,
                                    escape_ident(target_col),
                                    mapped_sql_type,
                                    key_kw,
                                    if effective_nullable { "NULL" } else { "NOT NULL" },
                                    def_clause,
                                    auto_inc_clause,
                                    cmt
                                ))
                            }
                            _ => None,
                        };
                        (
                            policy.modify_column_type,
                            sql,
                            format!("Modify column {} -> {}", target_col, mapped_sql_type),
                        )
                    } else {
                        (
                            policy.modify_column_type,
                            None,
                            format!("Modify column {} -> {}", target_col, mapped_sql_type),
                        )
                    };
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: modify_action,
                    target_sql: modify_sql,
                    description: modify_desc,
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
            if is_column_excluded(table_ov, raw_name) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored modify of excluded column {}", raw_name),
                });
                return;
            }
            let Some(mapped_name) = resolve_mapped_target_column(target_cfg, table_ov, raw_name)
            else {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::ModifyColumn,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored modify of unmapped source column {}", raw_name),
                });
                return;
            };
            let tcol = apply_case(&mapped_name, case_strategy);
            let mut col = ColumnSchema::from_raw_type(tcol.clone(), data_type.to_string());
            let mut default_is_sql_null = false;
            let mut on_update_expr: Option<String> = None;
            for o in options {
                match o {
                    ColumnOption::Null => col.nullable = true,
                    ColumnOption::NotNull => col.nullable = false,
                    ColumnOption::Comment(c) => col.comment = Some(c),
                    ColumnOption::Default(expr) => {
                        default_is_sql_null = apply_default_expr_to_column(&mut col, &expr);
                    }
                    ColumnOption::OnUpdate(expr) => {
                        on_update_expr = Some(expr.to_string());
                    }
                    ColumnOption::DialectSpecific(tokens)
                        if tokens
                            .iter()
                            .any(|t| t.to_string().eq_ignore_ascii_case("AUTO_INCREMENT")) =>
                    {
                        col.auto_increment = true;
                    }
                    other @ ColumnOption::Generated {
                        generation_expr: Some(_),
                        ..
                    } => {
                        col.is_generated = true;
                        col.is_virtual_generated = is_virtual_generated_option(&other);
                    }
                    _ => {}
                }
            }
            if let Some(ref upd) = on_update_expr {
                if let Some(ref cur_def) = col.default_value {
                    if !cur_def.to_ascii_uppercase().contains("ON UPDATE") {
                        col.default_value = Some(format!("{} ON UPDATE {}", cur_def, upd));
                    }
                }
            }
            let existing_target_col = target_schema
                .and_then(|ts| ts.column(&tcol).or_else(|| ts.column(raw_name)));
            let is_unique_key_col = key_columns
                .iter()
                .any(|k| k.eq_ignore_ascii_case(raw_name) || k.eq_ignore_ascii_case(&tcol));
            let is_doris_key_col =
                is_unique_key_col || existing_target_col.is_some_and(|c| c.is_doris_key);
            let (raw_mapped, has_override) = match resolve_alter_mapped_type(
                source_engine,
                &col,
                is_doris_key_col,
                target_engine,
                ts_prec_override,
                table_ov,
                &[raw_name.as_str(), mapped_name.as_str(), tcol.as_str()],
            ) {
                Ok(m) => m,
                Err(e) => {
                    out.push(TranslatedDdlOp {
                        kind: DdlEventKind::ModifyColumn,
                        source_db: source_db.to_string(),
                        source_table: source_table.to_string(),
                        new_source_table: None,
                        action: DdlAction::ErrorStop,
                        target_sql: None,
                        description: format!("FATAL_POLICY_ERROR: invalid column_type_override: {}", e),
                    });
                    return;
                }
            };
            let mapped = if target_engine == EngineType::Doris {
                if let Some(existing) = existing_target_col {
                    widen_only_doris_modify_type(existing, raw_mapped, has_override)
                } else {
                    raw_mapped
                }
            } else {
                raw_mapped
            };
            let mapped_sql_type = &mapped.sql_type;
            let target_already_nullable = target_engine == EngineType::Doris
                && existing_target_col.is_some_and(|c| c.nullable);
            // Doris UNIQUE KEY columns MUST remain NOT NULL; generated columns degrade to NULL.
            // Doris forbids changing an existing nullable column (including nullable DUPLICATE KEY
            // columns) to NOT NULL via MODIFY COLUMN; preserve NULL.
            let effective_nullable = if target_engine == EngineType::Doris && is_unique_key_col {
                false
            } else if col.is_generated || target_already_nullable {
                true
            } else {
                col.nullable
            };
            let mut def_clause = match target_engine {
                EngineType::Mysql | EngineType::Oceanbase
                    if policy.sync_default_value == DdlAction::AutoApply && !col.is_generated =>
                {
                    format_mysql_alter_default(
                        &col,
                        default_is_sql_null,
                        mapped_sql_type,
                        source_engine,
                    )
                }
                EngineType::Doris => resolve_doris_modify_default(
                    existing_target_col,
                    &col,
                    &mapped,
                    effective_nullable,
                    default_is_sql_null,
                    policy.sync_default_value,
                    source_engine,
                ),
                _ => String::new(),
            };
            if target_engine.is_mysql_protocol()
                && !col.is_generated
                && on_update_expr.is_some()
                && !def_clause.to_ascii_uppercase().contains("ON UPDATE")
            {
                let target_parsed = crate::types::parse_sql_type(mapped_sql_type);
                if matches!(target_parsed.base_type.as_str(), "datetime" | "timestamp") {
                    let fsp = target_parsed.args.first().copied().unwrap_or(0).min(6);
                    let ts_expr = if fsp > 0 {
                        format!("CURRENT_TIMESTAMP({})", fsp)
                    } else {
                        "CURRENT_TIMESTAMP".to_string()
                    };
                    def_clause.push_str(&format!(" ON UPDATE {}", ts_expr));
                }
            }
            let auto_inc_clause = if target_engine.is_mysql_protocol() && col.auto_increment {
                " AUTO_INCREMENT"
            } else {
                ""
            };
            let cmt = format_alter_comment(col.comment.as_deref(), target_engine);
            let key_kw = if target_engine == EngineType::Doris && is_doris_key_col {
                "KEY "
            } else {
                ""
            };
            let (modify_action, target_sql, modify_desc) = if target_engine == EngineType::Rustsql {
                match policy.modify_column_type {
                    DdlAction::Ignore => (
                        DdlAction::Ignore,
                        None,
                        format!("Ignored RustSQL column type change {} -> {}", tcol, mapped_sql_type),
                    ),
                    DdlAction::AutoApply | DdlAction::ErrorStop => (
                        DdlAction::ErrorStop,
                        None,
                        format!(
                            "FATAL_POLICY_ERROR: RustSQL (SQLite) 不支持原地修改列类型 ({} -> {})，请配置 modify_column_type=ignore 或手工重建表",
                            tcol, mapped_sql_type
                        ),
                    ),
                }
            } else if policy.modify_column_type == DdlAction::AutoApply
                && target_engine.is_relational_sql()
            {
                let sql = match target_engine {
                    EngineType::Postgres | EngineType::Kingbase => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped_sql_type
                    )),
                    EngineType::Snowflake => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET DATA TYPE {}",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped_sql_type
                    )),
                    EngineType::Sqlserver => Some(format!(
                        "ALTER TABLE {} ALTER COLUMN {} {} {};",
                        target_fq,
                        escape_ident_for_engine(&tcol, target_engine),
                        mapped_sql_type,
                        if effective_nullable { "NULL" } else { "NOT NULL" }
                    )),
                    EngineType::Clickhouse => {
                        let ch_ty = format_clickhouse_column_type(
                            mapped_sql_type,
                            effective_nullable,
                            is_unique_key_col,
                        );
                        Some(format!(
                            "ALTER TABLE {} MODIFY COLUMN {} {}",
                            target_fq,
                            escape_ident_for_engine(&tcol, target_engine),
                            ch_ty
                        ))
                    }
                    EngineType::Doris | EngineType::Mysql | EngineType::Oceanbase => Some(format!(
                        "ALTER TABLE {} MODIFY COLUMN {} {} {}{}{}{}{}",
                        target_fq,
                        escape_ident(&tcol),
                        mapped_sql_type,
                        key_kw,
                        if effective_nullable { "NULL" } else { "NOT NULL" },
                        def_clause,
                        auto_inc_clause,
                        cmt
                    )),
                    _ => None,
                };
                (
                    policy.modify_column_type,
                    sql,
                    format!("Modify column {} -> {}", tcol, mapped_sql_type),
                )
            } else {
                (
                    policy.modify_column_type,
                    None,
                    format!("Modify column {} -> {}", tcol, mapped_sql_type),
                )
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::ModifyColumn,
                source_db: source_db.to_string(),
                source_table: source_table.to_string(),
                new_source_table: None,
                action: modify_action,
                target_sql,
                description: modify_desc,
            });
        }
        AlterTableOperation::RenameTable { table_name } => {
            let (ddb, dtbl) = split_object_name(&table_name, source_db);
            let (new_target_db, new_target_tbl) = if let Some(cfg) = target_cfg {
                resolve_target_names(&ddb, &dtbl, cfg)
            } else {
                (target_db.to_string(), apply_case(&dtbl, case_strategy))
            };
            if matches!(target_engine, EngineType::Doris | EngineType::Rustsql)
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
                        "FATAL_POLICY_ERROR: {} 不支持跨库 RENAME TABLE ({}.{} -> {}.{})",
                        target_engine.as_str(),
                        target_db,
                        target_table,
                        new_target_db,
                        new_target_tbl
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
            let raw_col = &column_name.value;
            if is_column_excluded(table_ov, raw_col) {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::AlterDefault,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!("Ignored alter default on excluded column {}", raw_col),
                });
                return;
            }
            let Some(mapped_col) = resolve_mapped_target_column(target_cfg, table_ov, raw_col)
            else {
                out.push(TranslatedDdlOp {
                    kind: DdlEventKind::AlterDefault,
                    source_db: source_db.to_string(),
                    source_table: source_table.to_string(),
                    new_source_table: None,
                    action: DdlAction::Ignore,
                    target_sql: None,
                    description: format!(
                        "Ignored alter default on unmapped source column {}",
                        raw_col
                    ),
                });
                return;
            };
            let tcol = apply_case(&mapped_col, case_strategy);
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
