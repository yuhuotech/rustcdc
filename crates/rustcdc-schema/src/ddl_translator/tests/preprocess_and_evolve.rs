use crate::ddl_translator::lexer::{split_top_level_commas, strip_non_conditional_comments};
use crate::ddl_translator::preprocess::{
    is_benign_noop_alter_clause, is_pure_table_options_clause,
};
use crate::ddl_translator::sql_ast::{
    extract_fallback_ddl_target, format_alter_comment, format_mysql_alter_default,
    parse_mysql_bit_literal,
};
use crate::ddl_translator::{
    evaluate_ddl_error, evolve_source_schema_from_mysql_ddl, translate_mysql_ddl,
    translate_mysql_ddl_with_context, DdlErrorDecision, DdlEventKind,
};
use crate::types::{ColumnSchema, TableSchema};
use rustcdc_protocol::{
    CaseStrategy, DdlAction, DdlErrorPolicy, DdlPolicyConfig, EngineType, RealtimeTargetConfig,
};

#[test]
fn evolves_source_schema_point_in_time_for_add_drop_rename_modify() {
    let mut s = TableSchema {
        database: "db1".into(),
        table: "m_events".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("name", "varchar(64)"),
            ColumnSchema::from_raw_type("legacy_col", "varchar(32)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`m_events` ADD COLUMN `extra_col` VARCHAR(32) NULL",
        ""
    ));
    let names: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["id", "name", "legacy_col", "extra_col"]);

    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`m_events` DROP COLUMN `legacy_col`",
        ""
    ));
    let names2: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names2, vec!["id", "name", "extra_col"]);

    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`m_events` RENAME COLUMN `extra_col` TO `ext_v2`",
        ""
    ));
    let names3: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names3, vec!["id", "name", "ext_v2"]);
}
#[test]
fn evolve_source_schema_keeps_both_virtual_and_stored_generated_columns() {
    let mut s = TableSchema {
        database: "db1".into(),
        table: "t1".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("price", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    // Oracle MySQL 5.7/8.0 & TXSQL DO include VIRTUAL generated columns in binlog row images
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `v_total` INT GENERATED ALWAYS AS (price * 2) VIRTUAL",
        "db1"
    ));
    let names: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["id", "price", "v_total"]);
    assert!(s.column("v_total").unwrap().is_generated);
    assert!(s.column("v_total").unwrap().is_virtual_generated);

    // Stored and second virtual generated columns are both preserved with accurate flags
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `s_total` INT GENERATED ALWAYS AS (price * 2) STORED, ADD COLUMN `v2` INT AS (price + 1) VIRTUAL",
        "db1"
    ));
    let names2: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names2, vec!["id", "price", "v_total", "s_total", "v2"]);
    assert!(s.column("s_total").unwrap().is_generated);
    assert!(!s.column("s_total").unwrap().is_virtual_generated);
    assert!(s.column("v2").unwrap().is_generated);
    assert!(s.column("v2").unwrap().is_virtual_generated);
}
#[test]
fn preprocesses_collate_charset_zerofill_benign_index_table_options_and_paren_multi_add() {
    let policy = DdlPolicyConfig::default();

    // 1. Column-level CHARACTER SET / COLLATE / ZEROFILL (preserving quoted literal & column named `charset`)
    let ops_attrs = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` \
         ADD COLUMN `charset` VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NULL COMMENT 'COLLATE utf8 ZEROFILL', \
         MODIFY COLUMN `seq_no` INT(10) UNSIGNED ZEROFILL NOT NULL, \
         CHANGE COLUMN `old_code` `new_code` VARCHAR(64) CHARSET utf8mb4 COLLATE `utf8mb4_bin` NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops_attrs.len(), 4, "ops={:?}", ops_attrs);
    assert_eq!(ops_attrs[0].kind, DdlEventKind::AddColumn);
    assert!(ops_attrs[0]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("ADD COLUMN `charset` VARCHAR(128) NULL COMMENT \"COLLATE utf8 ZEROFILL\""));
    assert_eq!(ops_attrs[1].kind, DdlEventKind::ModifyColumn);
    assert_eq!(ops_attrs[2].kind, DdlEventKind::RenameColumn);
    assert_eq!(ops_attrs[3].kind, DdlEventKind::ModifyColumn);

    // 2. Pure benign ALTER TABLE statements emit ignored Other (NOT UnparsedAlter!)
    for benign_sql in [
        "ALTER TABLE `ec`.`orders` DROP INDEX `idx_created_at`",
        "ALTER TABLE `ec`.`orders` DROP KEY `uk_code`, DROP FOREIGN KEY `fk_user`",
        "ALTER TABLE `ec`.`orders` ADD INDEX `idx_uid` (`user_id`), ADD FULLTEXT INDEX `ft_note` (`note`)",
        "ALTER TABLE `ec`.`orders` COMMENT = 'orders table'",
        "ALTER TABLE `ec`.`orders` ENGINE=InnoDB AUTO_INCREMENT=1000 DEFAULT CHARSET=utf8mb4 ROW_FORMAT=DYNAMIC",
        "ALTER TABLE `ec`.`orders` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
    ] {
        let ops = translate_mysql_ddl(
            benign_sql,
            "ec",
            "ods",
            "orders",
            EngineType::Doris,
            CaseStrategy::KeepSource,
            &policy,
            None,
        );
        assert_eq!(ops.len(), 1, "sql={} ops={:?}", benign_sql, ops);
        assert_eq!(ops[0].kind, DdlEventKind::Other, "sql={}", benign_sql);
        assert_eq!(ops[0].action, DdlAction::Ignore, "sql={}", benign_sql);
        assert!(ops[0].target_sql.is_none());
    }

    // 3. Mixed benign + column-mutating ALTER TABLE strips benign clauses and translates column ops
    let mixed = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP INDEX `idx_old`, ADD COLUMN `vip` TINYINT(1) NULL, COMMENT='updated', ALGORITHM=INPLACE",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(mixed.len(), 1, "ops={:?}", mixed);
    assert_eq!(mixed[0].kind, DdlEventKind::AddColumn);
    assert!(mixed[0].target_sql.as_deref().unwrap().contains("ADD COLUMN `vip` TINYINT NULL"));

    // 4. Parenthesized multi-column ADD [COLUMN] (col1 ..., col2 ...) expands into separate ADD COLUMNs
    let multi_add = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` ADD COLUMN (`a` INT ZEROFILL NOT NULL, `b` VARCHAR(32) COLLATE utf8mb4_bin DEFAULT 'x,y')",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(multi_add.len(), 2, "ops={:?}", multi_add);
    assert_eq!(multi_add[0].kind, DdlEventKind::AddColumn);
    assert!(multi_add[0].target_sql.as_deref().unwrap().contains("ADD COLUMN `a` INT NULL"));
    assert_eq!(multi_add[1].kind, DdlEventKind::AddColumn);
    assert!(multi_add[1]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("ADD COLUMN `b` VARCHAR(128) NULL"));
}
#[test]
fn doris_key_modify_preserves_not_null_evolve_updates_uk_generated_and_pg_cross_schema_rename() {
    use std::collections::BTreeMap;
    use rustcdc_protocol::{NameMatchStrategy, SystemMetadataConfig, WriteMode};

    let policy = DdlPolicyConfig::default();

    // 1. Doris MODIFY/CHANGE on KEY column without explicit NOT NULL must NEVER emit `KEY NULL`
    let mod_key = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`orders` MODIFY COLUMN `order_id` VARCHAR(128)",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &["order_id".to_string()],
    );
    assert_eq!(
        mod_key[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `order_id` VARCHAR(512) KEY NOT NULL")
    );
    let chg_key = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `order_id` `oid` VARCHAR(128) NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &["order_id".to_string()],
    );
    assert_eq!(
        chg_key[1].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `oid` VARCHAR(512) KEY NOT NULL")
    );

    // 2. evolve_source_schema updates unique_keys, updates is_generated, and returns false on absent col
    let mut s = TableSchema {
        database: "db1".into(),
        table: "t1".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("code", "varchar(32)"),
            ColumnSchema::from_raw_type("tenant", "bigint"),
            ColumnSchema::from_raw_type("calc", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![
            vec!["code".into()],
            vec!["tenant".into(), "code".into()],
        ],
        comment: None,
        table_model: None,
    };

    // RenameColumn updates unique_keys
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` RENAME COLUMN `code` TO `sku_code`",
        "db1"
    ));
    assert_eq!(
        s.unique_keys,
        vec![
            vec!["sku_code".to_string()],
            vec!["tenant".to_string(), "sku_code".to_string()],
        ]
    );

    // ChangeColumn updates unique_keys AND sets is_generated from STORED GENERATED
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` CHANGE COLUMN `sku_code` `item_code` VARCHAR(64) NOT NULL, \
         MODIFY COLUMN `calc` INT GENERATED ALWAYS AS (tenant * 2) STORED",
        "db1"
    ));
    assert_eq!(
        s.unique_keys,
        vec![
            vec!["item_code".to_string()],
            vec!["tenant".to_string(), "item_code".to_string()],
        ]
    );
    assert!(s.column("calc").unwrap().is_generated);

    // Modifying STORED GENERATED back to normal clears is_generated
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` MODIFY COLUMN `calc` INT NOT NULL",
        "db1"
    ));
    assert!(!s.column("calc").unwrap().is_generated);

    // DropColumn removes unique keys referencing dropped column
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` DROP COLUMN `item_code`",
        "db1"
    ));
    assert!(s.unique_keys.is_empty());

    // ModifyColumn / ChangeColumn targeting absent column (e.g. VIRTUAL materialized to STORED) returns false!
    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` MODIFY COLUMN `was_virtual` INT GENERATED ALWAYS AS (id + 1) STORED",
        "db1"
    ));
    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` CHANGE COLUMN `was_virtual` `now_real` INT NOT NULL",
        "db1"
    ));

    // 3. Cross-schema RENAME TABLE targeting PostgreSQL emits SET SCHEMA + RENAME TO (or SET SCHEMA alone)
    let pg_cfg = RealtimeTargetConfig {
        engine_type: EngineType::Postgres,
        data_source_id: 2,
        write_mode: WriteMode::Upsert,
        db_match_strategy: NameMatchStrategy::SameAsSource,
        custom_db_name: None,
        table_match_strategy: NameMatchStrategy::SameAsSource,
        custom_table_template: None,
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: SystemMetadataConfig::default(),
        table_overrides: vec![],
        field_mappings: vec![],
        advanced_params: BTreeMap::new(),
    };
    let rename_policy = DdlPolicyConfig {
        rename_table: DdlAction::AutoApply,
        ..Default::default()
    };

    let pg_move_rename = translate_mysql_ddl_with_context(
        "RENAME TABLE `s1`.`orders` TO `s2`.`orders_v2`",
        "s1",
        "s1",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &rename_policy,
        None,
        Some(&pg_cfg),
        &[],
    );
    assert_eq!(
        pg_move_rename[0].target_sql.as_deref(),
        Some("ALTER TABLE \"s1\".\"orders\" SET SCHEMA \"s2\"; ALTER TABLE \"s2\".\"orders\" RENAME TO \"orders_v2\"")
    );

    let pg_move_only = translate_mysql_ddl_with_context(
        "ALTER TABLE `s1`.`orders` RENAME TO `s2`.`orders`",
        "s1",
        "s1",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &rename_policy,
        None,
        Some(&pg_cfg),
        &[],
    );
    assert_eq!(
        pg_move_only[0].target_sql.as_deref(),
        Some("ALTER TABLE \"s1\".\"orders\" SET SCHEMA \"s2\"")
    );
}
#[test]
fn pure_lexer_comment_stripping_and_comma_splitting_preserve_quotes() {
    let sql = "/* drop me */ /*!50000 ADD COLUMN */ /*+ HINT */ 'a -- b # c /* d */' -- line\n# hash\n--no_space";
    let stripped = strip_non_conditional_comments(sql);
    assert!(stripped.contains("/*!50000 ADD COLUMN */"));
    assert!(stripped.contains("/*+ HINT */"));
    assert!(stripped.contains("'a -- b # c /* d */'"));
    assert!(stripped.contains("--no_space"));
    assert!(!stripped.contains("drop me"));
    assert!(!stripped.contains("line"));
    assert!(!stripped.contains("hash"));

    let parts = split_top_level_commas(
        "ADD COLUMN a DECIMAL(10, 2) DEFAULT 'x,y', MODIFY COLUMN `b,c` VARCHAR(32) COMMENT 'a\\'b,c'",
    );
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0], "ADD COLUMN a DECIMAL(10, 2) DEFAULT 'x,y'");
    assert_eq!(
        parts[1],
        "MODIFY COLUMN `b,c` VARCHAR(32) COMMENT 'a\\'b,c'"
    );
}
#[test]
fn pure_formatting_bit_literal_benign_clauses_and_fallback_target_helpers() {
    assert_eq!(parse_mysql_bit_literal("b'101'"), Some(5));
    assert_eq!(parse_mysql_bit_literal("B'0'"), Some(0));
    assert_eq!(parse_mysql_bit_literal("b'102'"), None);
    assert_eq!(parse_mysql_bit_literal("b''"), None);

    let mut col = ColumnSchema::from_raw_type("c", "datetime");
    col.nullable = true;
    assert_eq!(
        format_mysql_alter_default(&col, true, "DATETIME", EngineType::Mysql),
        " DEFAULT NULL"
    );
    col.nullable = false;
    assert_eq!(
        format_mysql_alter_default(&col, true, "DATETIME", EngineType::Mysql),
        ""
    );
    col.default_value = Some("CURRENT_TIMESTAMP(3)".into());
    assert_eq!(
        format_mysql_alter_default(&col, false, "DATETIME(3)", EngineType::Mysql),
        " DEFAULT CURRENT_TIMESTAMP(3)"
    );
    assert_eq!(
        format_mysql_alter_default(&col, false, "DATETIME", EngineType::Mysql),
        " DEFAULT CURRENT_TIMESTAMP"
    );
    col.default_value = Some("0000-00-00 00:00:00".into());
    assert_eq!(
        format_mysql_alter_default(&col, false, "DATETIME", EngineType::Mysql),
        " DEFAULT '1970-01-01 00:00:00'"
    );
    let mut date_col = ColumnSchema::from_raw_type("d", "date");
    date_col.default_value = Some("0000-00-00".into());
    assert_eq!(
        format_mysql_alter_default(&date_col, false, "DATE", EngineType::Mysql),
        " DEFAULT '1970-01-01'"
    );
    let mut expr_col = ColumnSchema::from_raw_type("u", "varchar(36)");
    expr_col.default_is_expr = true;
    expr_col.default_value = Some("uuid()".into());
    assert_eq!(
        format_mysql_alter_default(&expr_col, false, "VARCHAR(36)", EngineType::Mysql),
        " DEFAULT (uuid())"
    );
    expr_col.default_value = Some("(uuid())".into());
    assert_eq!(
        format_mysql_alter_default(&expr_col, false, "VARCHAR(36)", EngineType::Mysql),
        " DEFAULT (uuid())"
    );

    assert_eq!(
        format_alter_comment(Some("a'b\\c\nd"), EngineType::Mysql),
        " COMMENT 'a''b\\\\c\\nd'"
    );
    assert_eq!(
        format_alter_comment(Some("a\"b\\c\nd"), EngineType::Doris),
        " COMMENT \"a\\\"b\\\\c\\nd\""
    );
    assert_eq!(format_alter_comment(Some("x"), EngineType::Postgres), "");

    assert_eq!(
        extract_fallback_ddl_target("CREATE TABLE IF NOT EXISTS `s1`.`t1` (id INT)", "def"),
        Some(("s1".to_string(), "t1".to_string()))
    );
    assert_eq!(
        extract_fallback_ddl_target("DROP TABLE IF EXISTS t2", "def"),
        Some(("def".to_string(), "t2".to_string()))
    );

    assert!(is_benign_noop_alter_clause(
        "ADD CONSTRAINT `fk_u` FOREIGN KEY (`uid`) REFERENCES `u`(`id`)"
    ));
    assert!(is_benign_noop_alter_clause("ADD CONSTRAINT UNIQUE (`code`)"));
    assert!(is_pure_table_options_clause(
        "FORCE STATS_PERSISTENT=DEFAULT DATA DIRECTORY='/tmp'"
    ));
    assert!(!is_benign_noop_alter_clause("ADD COLUMN `x` INT"));

    assert_eq!(
        evaluate_ddl_error(
            DdlErrorPolicy::IgnoreIfConsistent,
            "Can not shorten varchar length"
        ),
        DdlErrorDecision::Fail
    );
}

#[test]
fn preprocess_handles_quoted_charset_after_zerofill_mysql_unsigned_decimals_floats_and_drop_partition_force() {
    let policy = DdlPolicyConfig {
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. Single-quoted CHARACTER SET / COLLATE, AFTER zerofill / AFTER signed, INT SIGNED
    let ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` \
         ADD COLUMN `c1` VARCHAR(32) CHARACTER SET 'utf8mb4' COLLATE 'utf8mb4_bin' NULL AFTER zerofill, \
         ADD COLUMN `c2` INT(10) SIGNED NOT NULL AFTER signed, \
         ADD COLUMN `c3` DECIMAL(12, 4) UNSIGNED NOT NULL, \
         ADD COLUMN `c4` DECIMAL(10) UNSIGNED NULL, \
         ADD COLUMN `c5` FLOAT UNSIGNED NULL, \
         ADD COLUMN `c6` DOUBLE UNSIGNED NULL, \
         ADD COLUMN `c7` FLOAT(7, 4) NULL, \
         ADD COLUMN `c8` DOUBLE(10, 2) NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops.len(), 8, "ops={:?}", ops);
    assert!(
        ops.iter().all(|o| o.kind == DdlEventKind::AddColumn),
        "all clauses must parse cleanly without UnparsedAlter: {:?}",
        ops
    );
    assert!(ops[2].target_sql.as_deref().unwrap().contains("DECIMALV3(12, 4)"));
    assert!(ops[3].target_sql.as_deref().unwrap().contains("DECIMALV3(10, 0)"));
    assert!(ops[4].target_sql.as_deref().unwrap().contains("FLOAT"));
    assert!(ops[5].target_sql.as_deref().unwrap().contains("DOUBLE"));
    assert!(ops[6].target_sql.as_deref().unwrap().contains("FLOAT"));
    assert!(ops[7].target_sql.as_deref().unwrap().contains("DOUBLE"));

    // Verify `AFTER zerofill` actually positions the column after `zerofill` in evolve!
    let mut s = TableSchema {
        database: "ec".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("zerofill", "int"),
            ColumnSchema::from_raw_type("tail", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `ec`.`orders` ADD COLUMN `mid` INT ZEROFILL NOT NULL AFTER zerofill",
        "ec"
    ));
    let names: Vec<&str> = s.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["id", "zerofill", "mid", "tail"]);

    // 2. `DROP PARTITION p1, FORCE` must NOT absorb `FORCE` as a partition name
    let part_force = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION p1, FORCE",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(part_force.len(), 1, "ops={:?}", part_force);
    assert_eq!(part_force[0].kind, DdlEventKind::DropPartition);
    assert_eq!(
        part_force[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` DROP PARTITION IF EXISTS `p1`")
    );
}

#[test]
fn evolve_triggers_reintrospection_on_missing_after_constraints_inline_pk_and_keeps_pk_not_null() {
    let make_schema = || {
        let mut id = ColumnSchema::from_raw_type("id", "bigint");
        id.is_primary_key = true;
        id.nullable = false;
        let name = ColumnSchema::from_raw_type("name", "varchar(64)");
        TableSchema {
            database: "db1".into(),
            table: "t1".into(),
            columns: vec![id, name],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: None,
        }
    };

    // 1. Missing AFTER column returns false without mutating schema
    let mut s1 = make_schema();
    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s1,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `x` INT AFTER `no_such_col`",
        "db1"
    ));
    assert_eq!(s1.columns.len(), 2);

    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s1,
        "ALTER TABLE `db1`.`t1` MODIFY COLUMN `name` VARCHAR(128) AFTER `no_such_col`",
        "db1"
    ));
    assert_eq!(s1.column("name").unwrap().raw_column_type, "varchar(64)");

    // 2. Constraint / PK changes return false to trigger live re-introspection
    for ddl in [
        "ALTER TABLE `db1`.`t1` ADD CONSTRAINT `pk_t1` PRIMARY KEY (`id`)",
        "ALTER TABLE `db1`.`t1` DROP PRIMARY KEY",
        "ALTER TABLE `db1`.`t1` DROP CONSTRAINT `chk_1`",
        "ALTER TABLE `db1`.`t1` ADD COLUMN `pk2` BIGINT PRIMARY KEY",
    ] {
        let mut s = make_schema();
        assert!(
            !evolve_source_schema_from_mysql_ddl(&mut s, ddl, "db1"),
            "expected false for {}",
            ddl
        );
        assert_eq!(s.columns.len(), 2, "schema must remain untouched for {}", ddl);
    }

    // 3. MODIFY / CHANGE COLUMN on a primary key without explicit NOT NULL must keep nullable == false
    let mut s3 = make_schema();
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s3,
        "ALTER TABLE `db1`.`t1` MODIFY COLUMN `id` BIGINT UNSIGNED",
        "db1"
    ));
    assert!(!s3.column("id").unwrap().nullable);

    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s3,
        "ALTER TABLE `db1`.`t1` CHANGE COLUMN `id` `order_id` VARCHAR(64) NULL",
        "db1"
    ));
    assert!(!s3.column("order_id").unwrap().nullable);
    assert!(s3.column("order_id").unwrap().is_primary_key);
}

#[test]
fn unquote_ident_strips_single_matching_quote_pair_and_unescapes_doubled_quotes() {
    use crate::ddl_translator::sql_ast::unquote_ident;

    assert_eq!(unquote_ident("`orders`"), "orders");
    assert_eq!(unquote_ident("`a``b`"), "a`b");
    assert_eq!(unquote_ident("```quoted```"), "`quoted`");
    assert_eq!(unquote_ident("\"a\"\"b\""), "a\"b");
    assert_eq!(unquote_ident("\"\"\"x\"\"\""), "\"x\"");
    // Unquoted value with literal quote characters must remain intact
    assert_eq!(unquote_ident("plain"), "plain");
    assert_eq!(unquote_ident("`mismatch\""), "`mismatch\"");
}

#[test]
fn evolve_returns_false_on_missing_drop_or_rename_column_and_wraps_compound_paren_expr_default() {
    let mut expr_col = ColumnSchema::from_raw_type("n", "int");
    expr_col.default_is_expr = true;
    expr_col.default_value = Some("(1) + (2)".into());
    assert_eq!(
        format_mysql_alter_default(&expr_col, false, "INT", EngineType::Mysql),
        " DEFAULT ((1) + (2))"
    );

    let make_schema = || TableSchema {
        database: "db1".into(),
        table: "t1".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("name", "varchar(64)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };

    // Multi-clause ALTER with missing DROP COLUMN (without IF EXISTS) MUST return false
    let mut s1 = make_schema();
    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s1,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `extra` INT, DROP COLUMN `nonexistent`",
        "db1"
    ));
    assert_eq!(s1.columns.len(), 2, "failed evolve must not mutate schema");

    // Multi-clause ALTER with missing RENAME COLUMN MUST return false
    let mut s2 = make_schema();
    assert!(!evolve_source_schema_from_mysql_ddl(
        &mut s2,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `extra` INT, RENAME COLUMN `ghost` TO `ghost2`",
        "db1"
    ));
    assert_eq!(s2.columns.len(), 2, "failed evolve must not mutate schema");

    // DROP COLUMN IF EXISTS on missing column alongside valid ADD COLUMN remains allowed
    let mut s3 = make_schema();
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut s3,
        "ALTER TABLE `db1`.`t1` ADD COLUMN `extra` INT, DROP COLUMN IF EXISTS `nonexistent`",
        "db1"
    ));
    assert_eq!(s3.columns.len(), 3);
}

#[test]
fn review2_evolve_modify_after_missing_column_returns_false() {
    let mut s = TableSchema {
        database: "db1".into(),
        table: "t1".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("name", "varchar(32)"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    let ok = evolve_source_schema_from_mysql_ddl(
        &mut s,
        "ALTER TABLE `db1`.`t1` MODIFY COLUMN `name` VARCHAR(64) AFTER `non_existent_col`",
        "db1",
    );
    assert!(
        !ok,
        "MODIFY COLUMN AFTER missing column must return false to trigger live re-introspection"
    );
}
