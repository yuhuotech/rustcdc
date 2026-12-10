use super::lexer::{
    read_sql_ident_at, read_word_at, skip_ws, split_top_level_commas, strip_leading_sql_comments,
};
use super::sql_ast::{
    escape_ident, escape_ident_for_engine, format_postgres_rename_table_sql, unquote_ident,
};
use super::{DdlEventKind, TranslatedDdlOp};
use crate::naming::{apply_case, is_ghost_or_osc_temp_table, resolve_target_names};
use regex::Regex;
use std::sync::OnceLock;
use rustcdc_protocol::{
    CaseStrategy, DdlAction, DdlPolicyConfig, EngineType, RealtimeTargetConfig,
};

/// Detects `ALTER TABLE db.tbl DROP PARTITION p1, p2` and `ALTER TABLE db.tbl TRUNCATE PARTITION p1, p2`
/// so source partition data drops are explicitly governed by `policy.truncate_table` instead of silently skipped.
/// Partition name capture is strictly bounded to comma-separated SQL identifiers (or `ALL`) so
/// subsequent `, ADD COLUMN ...` clauses can NEVER be swallowed (CORE-P0-10).
#[allow(clippy::too_many_arguments)]
pub(super) fn try_translate_partition_ddl(
    sql: &str,
    default_source_db: &str,
    target_db: &str,
    target_table: &str,
    target_engine: EngineType,
    case_strategy: CaseStrategy,
    policy: &DdlPolicyConfig,
    target_cfg: Option<&RealtimeTargetConfig>,
) -> Option<Vec<TranslatedDdlOp>> {
    static RE_PART: OnceLock<Regex> = OnceLock::new();
    let re = RE_PART.get_or_init(|| {
        Regex::new(
            r#"(?is)^ALTER\s+TABLE\s+(`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+)(?:\s*\.\s*(`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+))?\s+(DROP|TRUNCATE)\s+PARTITION\s+((?:`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+)(?:\s*,\s*(?:`(?:[^`]|``)+`|"(?:[^"]|"")+"|[A-Za-z0-9_$]+))*)\s*;?$"#,
        )
        .expect("valid partition ddl regex")
    });
    let cleaned = strip_leading_sql_comments(sql);
    let caps = re.captures(cleaned)?;
    let (sdb, stbl) = if let Some(m2) = caps.get(2) {
        (unquote_ident(caps.get(1)?.as_str()), unquote_ident(m2.as_str()))
    } else {
        (default_source_db.to_string(), unquote_ident(caps.get(1)?.as_str()))
    };
    let op_word = caps.get(3)?.as_str().to_ascii_uppercase();
    let part_list_raw = caps.get(4)?.as_str().trim();
    let parts: Vec<String> = split_top_level_commas(part_list_raw)
        .into_iter()
        .map(|p| unquote_ident(&p))
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        return None;
    }
    let (tdb, ttbl) = if let Some(cfg) = target_cfg {
        resolve_target_names(&sdb, &stbl, cfg)
    } else if !target_table.is_empty() {
        (target_db.to_string(), target_table.to_string())
    } else {
        (target_db.to_string(), apply_case(&stbl, case_strategy))
    };
    let target_fq = format!(
        "{}.{}",
        escape_ident_for_engine(&tdb, target_engine),
        escape_ident_for_engine(&ttbl, target_engine)
    );
    let kind = if op_word == "DROP" {
        DdlEventKind::DropPartition
    } else {
        DdlEventKind::TruncatePartition
    };
    let is_truncate_all =
        op_word == "TRUNCATE" && parts.len() == 1 && parts[0].eq_ignore_ascii_case("ALL");
    let mut out = Vec::new();
    if is_truncate_all {
        let target_sql = if policy.truncate_table == DdlAction::AutoApply {
            match target_engine {
                EngineType::Doris => Some(format!("TRUNCATE TABLE {}", target_fq)),
                EngineType::Mysql | EngineType::Oceanbase => {
                    Some(format!("ALTER TABLE {} TRUNCATE PARTITION ALL", target_fq))
                }
                _ => None,
            }
        } else {
            None
        };
        out.push(TranslatedDdlOp {
            kind,
            source_db: sdb,
            source_table: stbl,
            new_source_table: None,
            action: policy.truncate_table,
            target_sql,
            description: "TRUNCATE partition ALL".to_string(),
        });
        return Some(out);
    }
    if target_engine == EngineType::Doris {
        for p in &parts {
            let target_sql = if policy.truncate_table == DdlAction::AutoApply {
                if op_word == "DROP" {
                    Some(format!(
                        "ALTER TABLE {} DROP PARTITION IF EXISTS {}",
                        target_fq,
                        escape_ident(p)
                    ))
                } else {
                    Some(format!(
                        "TRUNCATE TABLE {} PARTITION ({})",
                        target_fq,
                        escape_ident(p)
                    ))
                }
            } else {
                None
            };
            out.push(TranslatedDdlOp {
                kind: kind.clone(),
                source_db: sdb.clone(),
                source_table: stbl.clone(),
                new_source_table: None,
                action: policy.truncate_table,
                target_sql,
                description: format!("{} partition {}", op_word, p),
            });
        }
    } else if matches!(target_engine, EngineType::Mysql | EngineType::Oceanbase) {
        let escaped_parts = parts
            .iter()
            .map(|p| escape_ident(p))
            .collect::<Vec<_>>()
            .join(", ");
        let target_sql = if policy.truncate_table == DdlAction::AutoApply {
            Some(format!(
                "ALTER TABLE {} {} PARTITION {}",
                target_fq, op_word, escaped_parts
            ))
        } else {
            None
        };
        out.push(TranslatedDdlOp {
            kind,
            source_db: sdb,
            source_table: stbl,
            new_source_table: None,
            action: policy.truncate_table,
            target_sql,
            description: format!("{} partition(s) {}", op_word, parts.join(", ")),
        });
    } else {
        // Non-MySQL/Doris engines (PG, SQL Server, ClickHouse, Snowflake, and non-relational targets)
        // do not share MySQL ALTER TABLE ... DROP/TRUNCATE PARTITION syntax.
        out.push(TranslatedDdlOp {
            kind,
            source_db: sdb,
            source_table: stbl,
            new_source_table: None,
            action: policy.truncate_table,
            target_sql: None,
            description: format!("{} partition(s) {}", op_word, parts.join(", ")),
        });
    }
    Some(out)
}

pub(super) fn strip_rename_table_prefix(sql: &str) -> Option<&str> {
    let cleaned = strip_leading_sql_comments(sql);
    let (w1, p1) = read_word_at(cleaned, 0)?;
    if !w1.eq_ignore_ascii_case("RENAME") {
        return None;
    }
    let (w2, p2) = read_word_at(cleaned, p1)?;
    if !w2.eq_ignore_ascii_case("TABLE") {
        return None;
    }
    let rest = cleaned[p2..].trim();
    if rest.is_empty() {
        None
    } else {
        Some(rest)
    }
}

fn read_qualified_table_at(
    s: &str,
    pos: usize,
    default_db: &str,
) -> Option<((String, String), usize)> {
    let (id1, p1) = read_sql_ident_at(s, pos)?;
    let dot_pos = skip_ws(s, p1);
    if dot_pos < s.len() && s.as_bytes()[dot_pos] == b'.' {
        let (id2, p2) = read_sql_ident_at(s, dot_pos + 1)?;
        Some(((unquote_ident(id1), unquote_ident(id2)), p2))
    } else {
        Some(((default_db.to_string(), unquote_ident(id1)), p1))
    }
}

/// Parses `old1 TO new1, old2 TO new2, ...` using quote-aware lexer scanning so table/database
/// identifiers containing commas, dots, spaces, doubled quotes, or the word `TO` parse accurately.
fn parse_rename_table_pairs(
    rename_body: &str,
    default_source_db: &str,
) -> Vec<((String, String), (String, String))> {
    let body = rename_body.trim().trim_end_matches(';').trim();
    let bytes = body.as_bytes();
    let mut pos = 0usize;
    let mut pairs = Vec::new();
    while pos < bytes.len() {
        let Some((src, p_after_src)) = read_qualified_table_at(body, pos, default_source_db) else {
            break;
        };
        let Some((kw_to, p_after_to)) = read_word_at(body, p_after_src) else {
            break;
        };
        if !kw_to.eq_ignore_ascii_case("TO") {
            break;
        }
        let Some((dst, p_after_dst)) = read_qualified_table_at(body, p_after_to, default_source_db)
        else {
            break;
        };
        pairs.push((src, dst));
        let next = skip_ws(body, p_after_dst);
        if next >= bytes.len() {
            break;
        }
        if bytes[next] == b',' {
            pos = next + 1;
        } else {
            break;
        }
    }
    pairs
}

pub(super) fn translate_rename_table(
    rename_body: &str,
    default_source_db: &str,
    target_db: &str,
    target_engine: EngineType,
    case_strategy: CaseStrategy,
    policy: &DdlPolicyConfig,
    target_cfg: Option<&RealtimeTargetConfig>,
) -> Vec<TranslatedDdlOp> {
    let pairs = parse_rename_table_pairs(rename_body, default_source_db);

    // Detect gh-ost / pt-osc cutover: `RENAME TABLE tbl TO _tbl_del, _tbl_gho TO tbl`
    let has_ghost = pairs.iter().any(|((_, s_tbl), (_, d_tbl))| {
        is_ghost_or_osc_temp_table(s_tbl) || is_ghost_or_osc_temp_table(d_tbl)
    });
    if has_ghost {
        // Find the real business table being swapped back in (`_tbl_gho TO tbl`)
        for ((_, s_tbl), (d_db, d_tbl)) in &pairs {
            if is_ghost_or_osc_temp_table(s_tbl) && !is_ghost_or_osc_temp_table(d_tbl) {
                return vec![TranslatedDdlOp {
                    kind: DdlEventKind::GhostCutOver,
                    source_db: d_db.clone(),
                    source_table: d_tbl.clone(),
                    new_source_table: None,
                    action: DdlAction::AutoApply,
                    target_sql: None, // Engine reloads schema & diffs columns cleanly
                    description: "gh-ost online schema cutover detected; trigger schema diff sync"
                        .to_string(),
                }];
            }
        }
        return Vec::new();
    }

    let mut out = Vec::new();
    for ((sdb, stbl), (ddb, dtbl)) in pairs {
        let (old_target_db, old_target_tbl) = if let Some(cfg) = target_cfg {
            resolve_target_names(&sdb, &stbl, cfg)
        } else {
            (target_db.to_string(), apply_case(&stbl, case_strategy))
        };
        let (new_target_db, new_target_tbl) = if let Some(cfg) = target_cfg {
            resolve_target_names(&ddb, &dtbl, cfg)
        } else {
            (target_db.to_string(), apply_case(&dtbl, case_strategy))
        };
        if target_engine == EngineType::Doris
            && !old_target_db.eq_ignore_ascii_case(&new_target_db)
        {
            let eff_action = if policy.rename_table == DdlAction::Ignore {
                DdlAction::Ignore
            } else {
                DdlAction::ErrorStop
            };
            out.push(TranslatedDdlOp {
                kind: DdlEventKind::RenameTable,
                source_db: sdb,
                source_table: stbl,
                new_source_table: Some((ddb, dtbl)),
                action: eff_action,
                target_sql: None,
                description: format!(
                    "FATAL_POLICY_ERROR: Doris 不支持跨库 RENAME TABLE ({}.{} -> {}.{})",
                    old_target_db, old_target_tbl, new_target_db, new_target_tbl
                ),
            });
            continue;
        }
        let target_sql = if policy.rename_table == DdlAction::AutoApply
            && target_engine.is_relational_sql()
        {
            match target_engine {
                EngineType::Doris => Some(format!(
                    "ALTER TABLE {}.{} RENAME {}",
                    escape_ident(&old_target_db),
                    escape_ident(&old_target_tbl),
                    escape_ident(&new_target_tbl)
                )),
                EngineType::Mysql | EngineType::Oceanbase => Some(format!(
                    "RENAME TABLE {}.{} TO {}.{}",
                    escape_ident(&old_target_db),
                    escape_ident(&old_target_tbl),
                    escape_ident(&new_target_db),
                    escape_ident(&new_target_tbl)
                )),
                EngineType::Postgres | EngineType::Kingbase => Some(
                    format_postgres_rename_table_sql(
                        &old_target_db,
                        &old_target_tbl,
                        &new_target_db,
                        &new_target_tbl,
                    ),
                ),
                _ => None,
            }
        } else {
            None
        };
        out.push(TranslatedDdlOp {
            kind: DdlEventKind::RenameTable,
            source_db: sdb,
            source_table: stbl,
            new_source_table: Some((ddb, dtbl.clone())),
            action: policy.rename_table,
            target_sql,
            description: format!("Rename table to {}", dtbl),
        });
    }
    out
}
