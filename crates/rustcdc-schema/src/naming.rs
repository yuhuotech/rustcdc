use regex::Regex;
use rustcdc_protocol::{
    CaseStrategy, DatabaseTableRule, NameMatchStrategy, RealtimeSourceConfig, RealtimeTargetConfig,
    TableScopeMode,
};

pub const SYSTEM_DATABASES: &[&str] = &[
    "information_schema",
    "mysql",
    "performance_schema",
    "sys",
    "__internal_schema",
];

pub fn is_system_database(db: &str) -> bool {
    SYSTEM_DATABASES
        .iter()
        .any(|sys| sys.eq_ignore_ascii_case(db))
}

/// Detects gh-ost (`_tbl_gho`, `_tbl_ghc`, `_tbl_del`) and pt-online-schema-change (`_tbl_new`, `_tbl_old`) temp tables.
pub fn is_ghost_or_osc_temp_table(table_name: &str) -> bool {
    let lower = table_name.to_ascii_lowercase();
    if !lower.starts_with('_') {
        return false;
    }
    lower.ends_with("_gho")
        || lower.ends_with("_ghc")
        || lower.ends_with("_del")
        || lower.ends_with("_new")
        || lower.ends_with("_old")
        || lower.ends_with("_osc_new")
        || lower.ends_with("_osc_old")
}

/// Maximum identifier length in MySQL, OceanBase, and Doris (64 characters/bytes).
pub const MAX_MYSQL_DORIS_IDENT_LEN: usize = 64;
/// Maximum identifier length in PostgreSQL and Kingbase (`NAMEDATALEN - 1` = 63 bytes).
pub const MAX_POSTGRES_IDENT_LEN: usize = 63;

fn clamp_ident_for_engine(ident: String, engine: rustcdc_protocol::EngineType) -> String {
    match engine {
        rustcdc_protocol::EngineType::Mysql
        | rustcdc_protocol::EngineType::Oceanbase
        | rustcdc_protocol::EngineType::Doris => {
            clamp_sql_identifier(&ident, MAX_MYSQL_DORIS_IDENT_LEN)
        }
        rustcdc_protocol::EngineType::Postgres | rustcdc_protocol::EngineType::Kingbase => {
            clamp_sql_identifier(&ident, MAX_POSTGRES_IDENT_LEN)
        }
        _ => ident,
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Clamps an identifier to `max_len` bytes/chars by appending a deterministic 8-hex FNV-1a hash
/// suffix (`_<8hex>`) when it exceeds `max_len`, preventing MySQL/Doris 64-char DDL rejections
/// while keeping distinct long templates collision-resistant.
pub fn clamp_sql_identifier(ident: &str, max_len: usize) -> String {
    if ident.len() <= max_len {
        return ident.to_string();
    }
    let suffix = format!("_{:08x}", (fnv1a_64(ident.as_bytes()) & 0xffff_ffff) as u32);
    let budget = max_len.saturating_sub(suffix.len());
    let mut cut = 0usize;
    for (idx, ch) in ident.char_indices() {
        let next = idx + ch.len_utf8();
        if next > budget {
            break;
        }
        cut = next;
    }
    format!("{}{}", &ident[..cut], suffix)
}

pub fn apply_case(ident: &str, strategy: CaseStrategy) -> String {
    match strategy {
        CaseStrategy::KeepSource => ident.to_string(),
        CaseStrategy::Upper => ident.to_ascii_uppercase(),
        CaseStrategy::Lower => ident.to_ascii_lowercase(),
    }
}

pub fn resolve_target_names(
    source_db: &str,
    source_table: &str,
    target: &RealtimeTargetConfig,
) -> (String, String) {
    // Check explicit per-table override first
    if let Some(ov) = target.table_overrides.iter().find(|o| {
        o.source_db.eq_ignore_ascii_case(source_db)
            && o.source_table.eq_ignore_ascii_case(source_table)
    }) {
        let db = ov
            .target_db
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| resolve_db_name(source_db, target));
        let tbl = ov
            .target_table
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| resolve_table_name(source_db, source_table, target));
        return (db, tbl);
    }

    (
        resolve_db_name(source_db, target),
        resolve_table_name(source_db, source_table, target),
    )
}

fn resolve_db_name(source_db: &str, target: &RealtimeTargetConfig) -> String {
    let raw = match target.db_match_strategy {
        NameMatchStrategy::SameAsSource => source_db.to_string(),
        NameMatchStrategy::Custom => {
            let tpl = target
                .custom_db_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(source_db);
            tpl.replace("${source_db}", source_db)
                .replace("${db}", source_db)
                .replace("${db_name}", source_db)
                .replace("${dbName}", source_db)
                .replace("${DB_NAME}", source_db)
        }
    };
    let cased = apply_case(&raw, target.case_strategy);
    clamp_ident_for_engine(cased, target.engine_type)
}

fn resolve_table_name(
    source_db: &str,
    source_table: &str,
    target: &RealtimeTargetConfig,
) -> String {
    let raw = match target.table_match_strategy {
        NameMatchStrategy::SameAsSource => source_table.to_string(),
        NameMatchStrategy::Custom => {
            let tpl = target
                .custom_table_template
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(source_table);
            tpl.replace("${source_db}", source_db)
                .replace("${source_table}", source_table)
                .replace("${db}", source_db)
                .replace("${table}", source_table)
                .replace("${db_name}", source_db)
                .replace("${dbName}", source_db)
                .replace("${DB_NAME}", source_db)
                .replace("${table_name}", source_table)
                .replace("${tableName}", source_table)
                .replace("${TABLE_NAME}", source_table)
        }
    };
    let cased = apply_case(&raw, target.case_strategy);
    clamp_ident_for_engine(cased, target.engine_type)
}

fn rule_applies_to_ds(rule_ds_id: Option<i64>, current_ds_id: i64) -> bool {
    match rule_ds_id {
        Some(ds_id) if current_ds_id > 0 => ds_id == current_ds_id,
        _ => true,
    }
}

/// Checks whether `(source_db, source_table)` matches the configured source table scope & filters.
pub fn matches_source_scope(
    source_db: &str,
    source_table: &str,
    cfg: &RealtimeSourceConfig,
) -> bool {
    if is_system_database(source_db) {
        return false;
    }
    if !cfg.sync_ghost_temp_tables && is_ghost_or_osc_temp_table(source_table) {
        return false;
    }
    match cfg.scope_mode {
        TableScopeMode::AllDatabases => true,
        TableScopeMode::SelectedTables => cfg.selected_tables.iter().any(|t| {
            rule_applies_to_ds(t.data_source_id, cfg.data_source_id)
                && t.database.eq_ignore_ascii_case(source_db)
                && t.table.eq_ignore_ascii_case(source_table)
        }),
        TableScopeMode::SelectedDatabases => cfg.database_rules.iter().any(|rule| {
            rule_applies_to_ds(rule.data_source_id, cfg.data_source_id)
                && matches_db_rule(source_db, source_table, rule)
        }),
    }
}

#[derive(Debug, Clone)]
enum CompiledDbPattern {
    Any,
    ExactOrRegex { exact: String, regex: Option<Regex> },
}

#[derive(Debug, Clone)]
struct CompiledDbRule {
    db: CompiledDbPattern,
    include_table: Regex,
    exclude_table: Option<Regex>,
}

/// Pre-compiled scope matcher validated upfront at task start so invalid regexes fail fast
/// instead of failing open, and hot CDC row loops perform zero regex compilations.
#[derive(Debug, Clone)]
pub struct CompiledScopeMatcher {
    scope_mode: TableScopeMode,
    sync_ghost_temp_tables: bool,
    selected_tables: Vec<(String, String)>,
    db_rules: Vec<CompiledDbRule>,
}

impl CompiledScopeMatcher {
    pub fn try_from_config(cfg: &RealtimeSourceConfig) -> Result<Self, String> {
        let mut db_rules = Vec::with_capacity(cfg.database_rules.len());
        for rule in &cfg.database_rules {
            if !rule_applies_to_ds(rule.data_source_id, cfg.data_source_id) {
                continue;
            }
            let db_raw = rule.database.trim();
            let db = if db_raw == "*" || db_raw == ".*" {
                CompiledDbPattern::Any
            } else {
                let regex = if db_raw.chars().any(|c| {
                    matches!(
                        c,
                        '*' | '+' | '?' | '[' | ']' | '(' | ')' | '{' | '}' | '|' | '^' | '$' | '\\' | '.'
                    )
                }) {
                    let re = Regex::new(&format!("^(?:{})$", db_raw))
                        .map_err(|e| format!("invalid database regex '{}': {}", db_raw, e))?;
                    Some(re)
                } else {
                    None
                };
                CompiledDbPattern::ExactOrRegex {
                    exact: db_raw.to_string(),
                    regex,
                }
            };

            let table_pat = if rule.table_regex.trim().is_empty() {
                ".*"
            } else {
                rule.table_regex.trim()
            };
            let include_table = Regex::new(&format!("^(?:{})$", table_pat))
                .map_err(|e| format!("invalid table_regex '{}': {}", table_pat, e))?;

            let exclude_table = if let Some(excl) = rule
                .exclude_table_regex
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(
                    Regex::new(&format!("^(?:{})$", excl))
                        .map_err(|e| format!("invalid exclude_table_regex '{}': {}", excl, e))?,
                )
            } else {
                None
            };

            db_rules.push(CompiledDbRule {
                db,
                include_table,
                exclude_table,
            });
        }

        let selected_tables = cfg
            .selected_tables
            .iter()
            .filter(|t| rule_applies_to_ds(t.data_source_id, cfg.data_source_id))
            .map(|t| (t.database.clone(), t.table.clone()))
            .collect();

        Ok(Self {
            scope_mode: cfg.scope_mode,
            sync_ghost_temp_tables: cfg.sync_ghost_temp_tables,
            selected_tables,
            db_rules,
        })
    }

    pub fn matches_database(&self, source_db: &str) -> bool {
        if is_system_database(source_db) {
            return false;
        }
        match self.scope_mode {
            TableScopeMode::AllDatabases => true,
            TableScopeMode::SelectedTables => self
                .selected_tables
                .iter()
                .any(|(d, _)| d.eq_ignore_ascii_case(source_db)),
            TableScopeMode::SelectedDatabases => self.db_rules.iter().any(|rule| match &rule.db {
                CompiledDbPattern::Any => true,
                CompiledDbPattern::ExactOrRegex { exact, regex } => {
                    exact.eq_ignore_ascii_case(source_db)
                        || regex.as_ref().is_some_and(|re| re.is_match(source_db))
                }
            }),
        }
    }

    pub fn matches(&self, source_db: &str, source_table: &str) -> bool {
        if is_system_database(source_db) {
            return false;
        }
        if !self.sync_ghost_temp_tables && is_ghost_or_osc_temp_table(source_table) {
            return false;
        }
        match self.scope_mode {
            TableScopeMode::AllDatabases => true,
            TableScopeMode::SelectedTables => self.selected_tables.iter().any(|(d, t)| {
                d.eq_ignore_ascii_case(source_db) && t.eq_ignore_ascii_case(source_table)
            }),
            TableScopeMode::SelectedDatabases => self.db_rules.iter().any(|rule| {
                let db_ok = match &rule.db {
                    CompiledDbPattern::Any => true,
                    CompiledDbPattern::ExactOrRegex { exact, regex } => {
                        exact.eq_ignore_ascii_case(source_db)
                            || regex.as_ref().is_some_and(|re| re.is_match(source_db))
                    }
                };
                if !db_ok || !rule.include_table.is_match(source_table) {
                    return false;
                }
                if let Some(excl) = &rule.exclude_table {
                    if excl.is_match(source_table) {
                        return false;
                    }
                }
                true
            }),
        }
    }
}

pub fn matches_db_rule(source_db: &str, source_table: &str, rule: &DatabaseTableRule) -> bool {
    // Support regex or exact match on database name
    let db_pat = rule.database.trim();
    let db_matched = if db_pat == "*"
        || db_pat == ".*"
        || db_pat.eq_ignore_ascii_case(source_db)
    {
        true
    } else if db_pat.is_empty() {
        false
    } else {
        Regex::new(&format!("^(?:{})$", db_pat))
            .map(|re| re.is_match(source_db))
            .unwrap_or(false)
    };
    if !db_matched {
        return false;
    }

    let table_pat = if rule.table_regex.trim().is_empty() {
        ".*"
    } else {
        rule.table_regex.trim()
    };
    let inc_ok = Regex::new(&format!("^(?:{})$", table_pat))
        .map(|re| re.is_match(source_table))
        .unwrap_or(false);
    if !inc_ok {
        return false;
    }

    if let Some(excl) = rule
        .exclude_table_regex
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // Fail-closed: an invalid exclude pattern must never silently include excluded tables.
        match Regex::new(&format!("^(?:{})$", excl)) {
            Ok(re) => {
                if re.is_match(source_table) {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use rustcdc_protocol::{
        ConsistencySemantics, EngineType, ReadMode, StartupPosition, SystemMetadataConfig,
        WriteMode,
    };

    #[test]
    fn ghost_temp_table_detection_works() {
        assert!(is_ghost_or_osc_temp_table("_orders_gho"));
        assert!(is_ghost_or_osc_temp_table("_orders_ghc"));
        assert!(is_ghost_or_osc_temp_table("_orders_del"));
        assert!(!is_ghost_or_osc_temp_table("orders_gho"));
        assert!(!is_ghost_or_osc_temp_table("orders"));
    }

    #[test]
    fn scope_matching_and_target_naming() {
        let src = RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: 1,
            extra_data_source_ids: vec![],
            scope_mode: TableScopeMode::SelectedDatabases,
            database_rules: vec![DatabaseTableRule {
                data_source_id: Some(1),
                database: "xjdw_ddp".to_string(),
                table_regex: "xjdw_.*".to_string(),
                exclude_table_regex: Some(".*_bak$".to_string()),
            }],
            selected_tables: vec![],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".to_string(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: BTreeMap::new(),
        };

        assert!(matches_source_scope("xjdw_ddp", "xjdw_task", &src));
        assert!(!matches_source_scope("xjdw_ddp", "xjdw_task_bak", &src));
        assert!(!matches_source_scope("xjdw_ddp", "_xjdw_task_gho", &src));
        assert!(!matches_source_scope("mysql", "user", &src));

        let tgt = RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: 2,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some("ods_${source_db}".to_string()),
            table_match_strategy: NameMatchStrategy::SameAsSource,
            custom_table_template: None,
            case_strategy: CaseStrategy::Lower,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: BTreeMap::new(),
        };
        let (db, tbl) = resolve_target_names("XJDW_DDP", "Order_Detail", &tgt);
        assert_eq!(db, "ods_xjdw_ddp");
        assert_eq!(tbl, "order_detail");
    }

    #[test]
    fn scope_matcher_filters_by_data_source_id_and_supports_brace_quantifier_regex() {
        let src = RealtimeSourceConfig {
            engine_type: EngineType::Mysql,
            data_source_id: 10,
            extra_data_source_ids: vec![20],
            scope_mode: TableScopeMode::SelectedDatabases,
            database_rules: vec![
                DatabaseTableRule {
                    data_source_id: Some(10),
                    database: "shop_0{1,2}".to_string(),
                    table_regex: "orders".to_string(),
                    exclude_table_regex: None,
                },
                DatabaseTableRule {
                    data_source_id: Some(20),
                    database: "other_db".to_string(),
                    table_regex: ".*".to_string(),
                    exclude_table_regex: None,
                },
            ],
            selected_tables: vec![],
            read_mode: ReadMode::FullAndIncremental,
            startup_position: StartupPosition::default(),
            consistency: ConsistencySemantics::AtLeastOnce,
            filtered_ops: vec![],
            timezone: "Asia/Shanghai".to_string(),
            sync_ghost_temp_tables: false,
            snapshot_fetch_size: 10_000,
            doris_incremental: None,
            advanced_params: BTreeMap::new(),
        };

        let matcher = CompiledScopeMatcher::try_from_config(&src).unwrap();
        assert!(matcher.matches("shop_0", "orders"));
        assert!(matcher.matches("shop_00", "orders"));
        assert!(!matcher.matches("shop_000", "orders"));
        // Rule belonging to ds 20 must NOT match ds 10
        assert!(!matcher.matches("other_db", "anything"));
        assert!(!matches_source_scope("other_db", "anything", &src));
    }

    #[test]
    fn clamps_mysql_doris_table_identifiers_over_64_chars_deterministically() {
        let tgt = RealtimeTargetConfig {
            engine_type: EngineType::Doris,
            data_source_id: 2,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::SameAsSource,
            custom_db_name: None,
            table_match_strategy: NameMatchStrategy::Custom,
            custom_table_template: Some("ods_${source_db}_${source_table}".to_string()),
            case_strategy: CaseStrategy::Lower,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: BTreeMap::new(),
        };
        let (_, t1) = resolve_target_names(
            "very_long_business_domain_database_name",
            "extremely_detailed_order_fulfillment_audit_log_table_v1",
            &tgt,
        );
        let (_, t2) = resolve_target_names(
            "very_long_business_domain_database_name",
            "extremely_detailed_order_fulfillment_audit_log_table_v2",
            &tgt,
        );
        let (_, t1_again) = resolve_target_names(
            "very_long_business_domain_database_name",
            "extremely_detailed_order_fulfillment_audit_log_table_v1",
            &tgt,
        );
        assert!(t1.len() <= 64, "t1={}", t1);
        assert!(t2.len() <= 64, "t2={}", t2);
        assert_eq!(t1, t1_again);
        assert_ne!(t1, t2);
    }

    #[test]
    fn clamps_oceanbase_64_postgres_kingbase_63_and_trims_db_rule() {
        let mk_cfg = |engine_type: EngineType| RealtimeTargetConfig {
            engine_type,
            data_source_id: 2,
            write_mode: WriteMode::Upsert,
            db_match_strategy: NameMatchStrategy::Custom,
            custom_db_name: Some("ods_${source_db}_${source_db}".to_string()),
            table_match_strategy: NameMatchStrategy::Custom,
            custom_table_template: Some("ods_${source_db}_${source_table}".to_string()),
            case_strategy: CaseStrategy::Lower,
            system_metadata: SystemMetadataConfig::default(),
            table_overrides: vec![],
            field_mappings: vec![],
            advanced_params: BTreeMap::new(),
        };
        let long_db = "very_long_business_domain_database_name_for_clamping";
        let long_tbl = "extremely_detailed_order_fulfillment_audit_log_table_v1";

        let (ob_db, ob_tbl) = resolve_target_names(long_db, long_tbl, &mk_cfg(EngineType::Oceanbase));
        assert!(ob_db.len() <= 64, "ob_db={}", ob_db);
        assert!(ob_tbl.len() <= 64, "ob_tbl={}", ob_tbl);

        for eng in [EngineType::Postgres, EngineType::Kingbase] {
            let (pg_db, pg_tbl) = resolve_target_names(long_db, long_tbl, &mk_cfg(eng));
            assert!(pg_db.len() <= 63, "eng={:?} pg_db={}", eng, pg_db);
            assert!(pg_tbl.len() <= 63, "eng={:?} pg_tbl={}", eng, pg_tbl);
        }

        // matches_db_rule must trim whitespace around rule.database
        let padded_exact = DatabaseTableRule {
            data_source_id: None,
            database: "  shop_db  ".to_string(),
            table_regex: "orders".to_string(),
            exclude_table_regex: None,
        };
        assert!(matches_db_rule("shop_db", "orders", &padded_exact));

        let padded_wildcard = DatabaseTableRule {
            data_source_id: None,
            database: " * ".to_string(),
            table_regex: ".*".to_string(),
            exclude_table_regex: None,
        };
        assert!(matches_db_rule("any_db", "any_tbl", &padded_wildcard));

        // Cloud-migration placeholder aliases (${table_name}, ${tableName}, ${TABLE_NAME}, ${dbName}, ...)
        let mut alias_cfg = mk_cfg(EngineType::Doris);
        alias_cfg.custom_db_name = Some("dw_${dbName}".to_string());
        alias_cfg.custom_table_template = Some("ods_${table_name}_${TABLE_NAME}".to_string());
        let (adb, atbl) = resolve_target_names("shop", "orders", &alias_cfg);
        assert_eq!(adb, "dw_shop");
        assert_eq!(atbl, "ods_orders_orders");
    }
}
