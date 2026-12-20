use crate::ddl_translator::lexer::strip_leading_sql_comments;
use crate::ddl_translator::partition_rename::try_translate_partition_ddl;
use crate::ddl_translator::{
    evaluate_ddl_error, evolve_source_schema_from_mysql_ddl, is_missing_database_or_schema_error,
    is_missing_table_error, is_table_already_exists_error, parse_mysql_create_table_schema,
    translate_ddl_with_source_engine, translate_mysql_ddl, translate_mysql_ddl_with_context,
    translate_mysql_ddl_with_target_schema, DdlErrorDecision, DdlEventKind,
};
use crate::types::{ColumnSchema, TableSchema};
use rustcdc_protocol::{
    CaseStrategy, DdlAction, DdlErrorPolicy, DdlPolicyConfig, EngineType, RealtimeTargetConfig,
};

#[test]
fn translates_alter_add_drop_rename_modify_for_doris() {
    let policy = DdlPolicyConfig::default();
    let sql = "ALTER TABLE `xjdw_ddp`.`orders` \
               ADD COLUMN `buyer_note` varchar(255) NULL COMMENT '买家备注', \
               DROP COLUMN `legacy_flag`, \
               MODIFY COLUMN `amount` decimal(20, 4) NOT NULL, \
               CHANGE COLUMN `old_col` `new_col` int(10) unsigned NULL";

    let ops = translate_mysql_ddl(
        sql,
        "xjdw_ddp",
        "ods_ddp",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops.len(), 5);
    assert_eq!(ops[0].kind, DdlEventKind::AddColumn);
    assert!(ops[0]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("ADD COLUMN `buyer_note` VARCHAR(1020) NULL"));
    assert_eq!(ops[1].kind, DdlEventKind::DropColumn);
    assert!(ops[1]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("DROP COLUMN `legacy_flag`"));
    assert_eq!(ops[2].kind, DdlEventKind::ModifyColumn);
    assert!(ops[2]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("MODIFY COLUMN `amount` DECIMALV3(20, 4) NOT NULL"));
    assert_eq!(ops[3].kind, DdlEventKind::RenameColumn);
    assert!(ops[3]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("RENAME COLUMN `old_col` `new_col`"));
    assert_eq!(ops[4].kind, DdlEventKind::ModifyColumn);
    assert!(ops[4]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("MODIFY COLUMN `new_col` BIGINT NULL"));
}
#[test]
fn detects_ghost_cutover_and_evaluates_error_policies() {
    let policy = DdlPolicyConfig::default();
    let ops = translate_mysql_ddl(
        "RENAME TABLE `ec`.`orders` TO `ec`.`_orders_del`, `ec`.`_orders_gho` TO `ec`.`orders`",
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, DdlEventKind::GhostCutOver);
    assert_eq!(ops[0].source_table, "orders");

    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::AllError, "Duplicate column name 'a'"),
        DdlErrorDecision::Fail
    );
    assert_eq!(
        evaluate_ddl_error(
            DdlErrorPolicy::IgnoreIfConsistent,
            "Duplicate column name 'a'"
        ),
        DdlErrorDecision::Ignore
    );
    assert_eq!(
        evaluate_ddl_error(
            DdlErrorPolicy::IgnoreIfCompatible,
            "Can not shorten varchar length"
        ),
        DdlErrorDecision::Ignore
    );
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreAll, "Any arbitrary error"),
        DdlErrorDecision::Ignore
    );

    // Leading comment + multiline RENAME TABLE for gh-ost cutover
    let commented_ops = translate_mysql_ddl(
        "/* gh-ost cutover */ RENAME\nTABLE `ec`.`orders` TO `ec`.`_orders_del`, `ec`.`_orders_gho` TO `ec`.`orders`",
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(commented_ops.len(), 1);
    assert_eq!(commented_ops[0].kind, DdlEventKind::GhostCutOver);

    // Online DDL clauses (ALGORITHM=INPLACE, LOCK=NONE) & MODIFY COLUMN AFTER reposition
    let online_sql = "ALTER TABLE `ec`.`orders` ADD COLUMN `ext_id` BIGINT NULL AFTER `id`, ALGORITHM=INPLACE, LOCK=NONE";
    let online_ops = translate_mysql_ddl(
        online_sql,
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(online_ops.len(), 1);
    assert_eq!(online_ops[0].kind, DdlEventKind::AddColumn);

    let mut schema = TableSchema {
        database: "ec".into(),
        table: "orders".into(),
        columns: vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("a", "int"),
            ColumnSchema::from_raw_type("b", "int"),
        ],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: None,
    };
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut schema,
        "ALTER TABLE `ec`.`orders` MODIFY COLUMN `b` BIGINT NOT NULL FIRST, ALGORITHM=INPLACE",
        "ec"
    ));
    let cols: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["b", "id", "a"]);

    // Quote-safe preprocessing: COMMENT 'LOCK=NONE ALGORITHM=COPY' must remain intact
    let quoted_sql = "ALTER TABLE `ec`.`orders` ADD COLUMN `note` VARCHAR(32) NULL COMMENT 'LOCK=NONE ALGORITHM=COPY', LOCK=NONE";
    let quoted_ops = translate_mysql_ddl(
        quoted_sql,
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(quoted_ops.len(), 1);
    assert!(quoted_ops[0]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("LOCK=NONE ALGORITHM=COPY"));

    // Partition DROP / TRUNCATE governed by truncate_table policy
    let part_policy = DdlPolicyConfig {
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };
    let part_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION `p202601`, `p202602`",
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &part_policy,
        None,
    );
    assert_eq!(part_ops.len(), 2);
    assert_eq!(part_ops[0].kind, DdlEventKind::DropPartition);
    assert!(part_ops[0]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("DROP PARTITION IF EXISTS `p202601`"));

    // VIRTUAL generated column ADD COLUMN must be translated to a regular target column so Doris
    // receives computed values from MySQL ROW binlog (matching WeData/InLong)
    let virt_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` ADD COLUMN `v` INT GENERATED ALWAYS AS (id + 1) VIRTUAL",
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(virt_ops.len(), 1);
    assert_eq!(virt_ops[0].kind, DdlEventKind::AddColumn);
    assert_eq!(
        virt_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods_ec`.`orders` ADD COLUMN `v` INT NULL")
    );

    // Truly unparsed ALTER TABLE returns UnparsedAlter instead of silent Other
    let unparsed_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` EXCHANGE PARTITION `p1` WITH TABLE `ec`.`orders_old`",
        "ec",
        "ods_ec",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(unparsed_ops.len(), 1);
    assert_eq!(unparsed_ops[0].kind, DdlEventKind::UnparsedAlter);
}
#[test]
fn translates_alter_ddl_for_postgres_with_double_quotes_and_alter_column_type() {
    let policy = DdlPolicyConfig::default();
    let sql = "ALTER TABLE `ec`.`orders` \
               ADD COLUMN `note` varchar(64) NULL, \
               DROP COLUMN `old_col`, \
               MODIFY COLUMN `amount` decimal(20, 4) NOT NULL, \
               RENAME COLUMN `a` TO `b`";
    let ops = translate_mysql_ddl(
        sql,
        "ec",
        "public",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops.len(), 4);
    assert_eq!(
        ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" ADD COLUMN \"note\" VARCHAR(64)")
    );
    assert_eq!(
        ops[1].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" DROP COLUMN \"old_col\"")
    );
    assert_eq!(
        ops[2].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" ALTER COLUMN \"amount\" TYPE NUMERIC(20, 4)")
    );
    let safe_using = crate::build_pg_safe_using_alter_sql(ops[2].target_sql.as_deref().unwrap())
        .expect("safe using sql");
    assert!(safe_using.contains("USING CASE WHEN btrim(\"amount\"::text)"));
    assert!(safe_using.contains("::NUMERIC(20, 4)"));
    assert_eq!(
        ops[3].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" RENAME COLUMN \"a\" TO \"b\"")
    );
}
#[test]
fn handles_virtual_expr_with_stored_word_doris_modify_key_and_change_col_without_rename() {
    let policy = DdlPolicyConfig::default();

    // 1. VIRTUAL column whose expression contains literal "STORED" translates cleanly to Doris ADD COLUMN
    let v_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` ADD COLUMN `v_flag` VARCHAR(32) GENERATED ALWAYS AS (CONCAT(status, '_STORED')) VIRTUAL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(v_ops.len(), 1, "ops={:?}", v_ops);
    assert_eq!(v_ops[0].kind, DdlEventKind::AddColumn);
    assert_eq!(
        v_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` ADD COLUMN `v_flag` VARCHAR(128) NULL")
    );

    // 2. ModifyColumn / ChangeColumn on VIRTUAL generated column also translates cleanly for Doris
    let v_mod = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` MODIFY COLUMN `v_flag` VARCHAR(64) AS (CONCAT(status, '_STORED')) VIRTUAL, CHANGE COLUMN `v_old` `v_new` INT AS (id + 1) VIRTUAL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(v_mod.len(), 3, "ops={:?}", v_mod);
    assert_eq!(v_mod[0].kind, DdlEventKind::ModifyColumn);
    assert_eq!(v_mod[1].kind, DdlEventKind::RenameColumn);
    assert_eq!(v_mod[2].kind, DdlEventKind::ModifyColumn);

    // 3. Doris MODIFY COLUMN on a KEY column must emit `KEY` keyword
    let key_ops = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`orders` MODIFY COLUMN `order_id` VARCHAR(128) NOT NULL",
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
    assert_eq!(key_ops.len(), 1);
    assert_eq!(
        key_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `order_id` VARCHAR(512) KEY NOT NULL")
    );

    // 4. CHANGE COLUMN when rename_column != AutoApply must target `old_c`, not `new_c`
    let no_rename_policy = DdlPolicyConfig {
        rename_column: DdlAction::Ignore,
        ..Default::default()
    };
    let chg_ops = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `old_id` `new_id` VARCHAR(128) NOT NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &no_rename_policy,
        None,
        None,
        &["old_id".to_string()],
    );
    assert_eq!(chg_ops.len(), 2);
    assert_eq!(chg_ops[0].kind, DdlEventKind::RenameColumn);
    assert!(chg_ops[0].target_sql.is_none());
    assert_eq!(chg_ops[1].kind, DdlEventKind::ModifyColumn);
    assert_eq!(
        chg_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `old_id` VARCHAR(512) KEY NOT NULL")
    );
}
#[test]
fn fixes_online_partition_ddl_truncate_all_defaults_comments_and_doris_cross_db_rename() {
    use std::collections::BTreeMap;
    use rustcdc_protocol::{NameMatchStrategy, SystemMetadataConfig, WriteMode};

    let policy = DdlPolicyConfig {
        truncate_table: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. Leading ALGORITHM=..., comma before ADD COLUMN + # comment
    let lead_ops = translate_mysql_ddl(
        "# migration\nALTER TABLE `ec`.`orders` ALGORITHM=INPLACE, LOCK=NONE, ADD COLUMN `tag` VARCHAR(32) NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(lead_ops.len(), 1);
    assert_eq!(lead_ops[0].kind, DdlEventKind::AddColumn);

    // 2. Partition DDL with trailing ALGORITHM=INPLACE, LOCK=NONE
    let part_online = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION `p1`, ALGORITHM=INPLACE, LOCK=NONE",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(part_online.len(), 1);
    assert_eq!(part_online[0].kind, DdlEventKind::DropPartition);
    assert_eq!(
        part_online[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` DROP PARTITION IF EXISTS `p1`")
    );

    // 3. TRUNCATE PARTITION ALL must NOT backtick `ALL`
    let trunc_all_mysql = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` TRUNCATE PARTITION ALL",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(
        trunc_all_mysql[0].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` TRUNCATE PARTITION ALL")
    );
    let trunc_all_doris = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` TRUNCATE PARTITION ALL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(
        trunc_all_doris[0].target_sql.as_deref(),
        Some("TRUNCATE TABLE `ods`.`orders`")
    );

    // 4. DEFAULT NULL, DEFAULT b'0', DEFAULT 'it''s', DEFAULT '"abc"'
    let def_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` \
         ADD COLUMN `a` VARCHAR(32) NULL DEFAULT NULL, \
         ADD COLUMN `b` BIT(1) NOT NULL DEFAULT b'0', \
         ADD COLUMN `c` VARCHAR(32) NOT NULL DEFAULT 'it''s', \
         ADD COLUMN `d` VARCHAR(32) NOT NULL DEFAULT '\"abc\"'",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(def_ops.len(), 4);
    assert!(
        def_ops[0].target_sql.as_deref().unwrap().ends_with("NULL DEFAULT NULL"),
        "sql={:?}",
        def_ops[0].target_sql
    );
    assert!(
        def_ops[1].target_sql.as_deref().unwrap().contains("DEFAULT b'0'"),
        "sql={:?}",
        def_ops[1].target_sql
    );
    assert!(
        def_ops[2].target_sql.as_deref().unwrap().contains("DEFAULT 'it''s'"),
        "sql={:?}",
        def_ops[2].target_sql
    );
    assert!(
        def_ops[3].target_sql.as_deref().unwrap().contains("DEFAULT '\"abc\"'"),
        "sql={:?}",
        def_ops[3].target_sql
    );

    // 5. Cross-DB RENAME TABLE targeting Doris must be explicitly rejected (ErrorStop, target_sql=None)
    let tgt_cfg = RealtimeTargetConfig {
        engine_type: EngineType::Doris,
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
    let xdb = translate_mysql_ddl_with_context(
        "RENAME TABLE `db1`.`orders` TO `db2`.`orders_v2`",
        "db1",
        "db1",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &rename_policy,
        None,
        Some(&tgt_cfg),
        &[],
    );
    assert_eq!(xdb.len(), 1);
    assert_eq!(xdb[0].action, DdlAction::ErrorStop);
    assert!(xdb[0].target_sql.is_none());
    assert!(xdb[0].description.contains("FATAL_POLICY_ERROR"));

    // 6. strip_leading_sql_comments preserves /*! ... */ conditional comments
    assert_eq!(
        strip_leading_sql_comments("# c1\n/* c2 */ /*!50000 ALTER TABLE t ADD COLUMN x INT */"),
        "/*!50000 ALTER TABLE t ADD COLUMN x INT */"
    );
}
#[test]
fn partition_ddl_does_not_swallow_following_add_column_and_mysql_change_col_honors_modify_policy() {
    let policy = DdlPolicyConfig {
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. Multi-action DROP PARTITION + ADD COLUMN must NOT swallow ADD COLUMN as partition name
    let multi = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION `p1`, `p2`, ADD COLUMN `tag` VARCHAR(32) NULL",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(multi.len(), 3, "ops={:?}", multi);
    assert_eq!(multi[0].kind, DdlEventKind::DropPartition);
    assert!(multi[0].target_sql.as_deref().unwrap().contains("`p1`"));
    assert_eq!(multi[1].kind, DdlEventKind::DropPartition);
    assert!(multi[1].target_sql.as_deref().unwrap().contains("`p2`"));
    assert_eq!(multi[2].kind, DdlEventKind::AddColumn);
    assert!(multi[2]
        .target_sql
        .as_deref()
        .unwrap()
        .contains("ADD COLUMN `tag` VARCHAR(128) NULL"));

    // Direct try_translate_partition_ddl rejects non-identifier tail
    assert!(try_translate_partition_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION `p1`, ADD COLUMN `tag` VARCHAR(32)",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    )
    .is_none());

    // 2. MySQL CHANGE COLUMN when rename=AutoApply & modify_column_type=ErrorStop MUST NOT emit CHANGE COLUMN
    let p_err = DdlPolicyConfig {
        rename_column: DdlAction::AutoApply,
        modify_column_type: DdlAction::ErrorStop,
        ..Default::default()
    };
    let ops_err = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `amt` `total` TINYINT NOT NULL",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &p_err,
        None,
    );
    assert!(
        ops_err.iter().all(|o| o.target_sql.is_none()),
        "ErrorStop modify_column_type must block SQL emission: {:?}",
        ops_err
    );
    assert!(
        ops_err
            .iter()
            .any(|o| o.kind == DdlEventKind::ModifyColumn && o.action == DdlAction::ErrorStop),
        "must emit ModifyColumn ErrorStop op: {:?}",
        ops_err
    );

    // 3. MySQL CHANGE COLUMN when rename=AutoApply & modify_column_type=Ignore emits rename-only RENAME COLUMN
    let p_ign = DdlPolicyConfig {
        rename_column: DdlAction::AutoApply,
        modify_column_type: DdlAction::Ignore,
        ..Default::default()
    };
    let ops_ign = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `amt` `total` TINYINT NOT NULL",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &p_ign,
        None,
    );
    assert_eq!(ops_ign.len(), 2, "ops={:?}", ops_ign);
    assert_eq!(ops_ign[0].kind, DdlEventKind::RenameColumn);
    assert_eq!(
        ops_ign[0].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` RENAME COLUMN `amt` TO `total`")
    );
    assert_eq!(ops_ign[1].kind, DdlEventKind::ModifyColumn);
    assert_eq!(ops_ign[1].action, DdlAction::Ignore);
    assert!(ops_ign[1].target_sql.is_none());
}

#[test]
fn translates_ddl_for_snowflake_clickhouse_sqlserver_and_non_relational_targets() {
    let policy = DdlPolicyConfig {
        drop_table: DdlAction::AutoApply,
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };

    let alter = "ALTER TABLE `ec`.`orders` \
                 ADD COLUMN `note` VARCHAR(64) NULL, \
                 ADD COLUMN `cnt` INT NOT NULL, \
                 RENAME COLUMN `old_a` TO `new_a`, \
                 MODIFY COLUMN `amount` DECIMAL(18, 4) NULL, \
                 CHANGE COLUMN `foo` `Foo` BIGINT NOT NULL";

    // 1. Snowflake uses double quotes, RENAME COLUMN ... TO ..., ALTER COLUMN ... SET DATA TYPE, case-sensitive rename
    let sf_ops = translate_mysql_ddl(
        alter,
        "ec",
        "ANALYTICS",
        "ORDERS",
        EngineType::Snowflake,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(sf_ops.len(), 6, "sf_ops={:?}", sf_ops);
    assert_eq!(
        sf_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"ANALYTICS\".\"ORDERS\" ADD COLUMN \"note\" VARCHAR(64)")
    );
    assert_eq!(
        sf_ops[2].target_sql.as_deref(),
        Some("ALTER TABLE \"ANALYTICS\".\"ORDERS\" RENAME COLUMN \"old_a\" TO \"new_a\"")
    );
    assert_eq!(
        sf_ops[3].target_sql.as_deref(),
        Some("ALTER TABLE \"ANALYTICS\".\"ORDERS\" ALTER COLUMN \"amount\" SET DATA TYPE NUMBER(18, 4)")
    );
    assert_eq!(sf_ops[4].kind, DdlEventKind::RenameColumn);
    assert_eq!(
        sf_ops[4].target_sql.as_deref(),
        Some("ALTER TABLE \"ANALYTICS\".\"ORDERS\" RENAME COLUMN \"foo\" TO \"Foo\"")
    );
    assert_eq!(sf_ops[5].kind, DdlEventKind::ModifyColumn);
    assert_eq!(
        sf_ops[5].target_sql.as_deref(),
        Some("ALTER TABLE \"ANALYTICS\".\"ORDERS\" ALTER COLUMN \"Foo\" SET DATA TYPE NUMBER(38, 0)")
    );

    // 2. ClickHouse uses Nullable(T) (never NULL/NOT NULL keywords), RENAME COLUMN ... TO ..., case-sensitive rename
    let ch_ops = translate_mysql_ddl(
        alter,
        "ec",
        "dwd",
        "orders",
        EngineType::Clickhouse,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ch_ops.len(), 6, "ch_ops={:?}", ch_ops);
    assert_eq!(
        ch_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` ADD COLUMN `note` Nullable(String)")
    );
    assert_eq!(
        ch_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` ADD COLUMN `cnt` Int32")
    );
    assert_eq!(
        ch_ops[2].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` RENAME COLUMN `old_a` TO `new_a`")
    );
    assert_eq!(
        ch_ops[3].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` MODIFY COLUMN `amount` Nullable(Decimal(18, 4))")
    );
    assert_eq!(
        ch_ops[4].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` RENAME COLUMN `foo` TO `Foo`")
    );
    assert_eq!(
        ch_ops[5].target_sql.as_deref(),
        Some("ALTER TABLE `dwd`.`orders` MODIFY COLUMN `Foo` Int64")
    );

    // 3. SQL Server uses EXEC sp_rename for RenameColumn & ChangeColumn, and keeps old_c when rename is not emitted
    let ms_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` RENAME COLUMN `a` TO `b`, CHANGE COLUMN `c` `d` BIGINT NOT NULL",
        "ec",
        "dbo",
        "orders",
        EngineType::Sqlserver,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ms_ops.len(), 3, "ms_ops={:?}", ms_ops);
    assert_eq!(
        ms_ops[0].target_sql.as_deref(),
        Some("EXEC sp_rename N'[dbo].[orders].[a]', N'b', N'COLUMN';")
    );
    assert_eq!(
        ms_ops[1].target_sql.as_deref(),
        Some("EXEC sp_rename N'[dbo].[orders].[c]', N'd', N'COLUMN';")
    );
    assert_eq!(
        ms_ops[2].target_sql.as_deref(),
        Some("ALTER TABLE [dbo].[orders] ALTER COLUMN [d] BIGINT NOT NULL;")
    );
    let ms_no_rename_policy = DdlPolicyConfig {
        rename_column: DdlAction::Ignore,
        ..Default::default()
    };
    let ms_no_ren = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `c` `d` BIGINT NOT NULL",
        "ec",
        "dbo",
        "orders",
        EngineType::Sqlserver,
        CaseStrategy::KeepSource,
        &ms_no_rename_policy,
        None,
    );
    assert!(ms_no_ren[0].target_sql.is_none());
    assert_eq!(
        ms_no_ren[1].target_sql.as_deref(),
        Some("ALTER TABLE [dbo].[orders] ALTER COLUMN [c] BIGINT NOT NULL;")
    );

    // 4. Non-relational engines (Kafka, Elasticsearch, MongoDB) MUST always return target_sql: None
    for non_rel in [EngineType::Kafka, EngineType::Elasticsearch, EngineType::Mongodb] {
        for ddl in [
            "DROP TABLE `ec`.`orders`",
            "TRUNCATE TABLE `ec`.`orders`",
            "ALTER TABLE `ec`.`orders` ADD COLUMN `x` INT, DROP COLUMN `y`, RENAME COLUMN `a` TO `b`, MODIFY COLUMN `z` BIGINT",
            "ALTER TABLE `ec`.`orders` DROP PARTITION `p1`",
        ] {
            let ops = translate_mysql_ddl(
                ddl,
                "ec",
                "tgt",
                "orders",
                non_rel,
                CaseStrategy::KeepSource,
                &policy,
                None,
            );
            assert!(
                ops.iter().all(|o| o.target_sql.is_none()),
                "non-relational {:?} emitted SQL for {}: {:?}",
                non_rel,
                ddl,
                ops
            );
        }
    }

    // 5. Case-sensitive CHANGE COLUMN rename for Postgres (`foo` -> `Foo`)
    let pg_case = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `foo` `Foo` INT NOT NULL",
        "ec",
        "public",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(pg_case.len(), 2, "pg_case={:?}", pg_case);
    assert_eq!(
        pg_case[0].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" RENAME COLUMN \"foo\" TO \"Foo\"")
    );
    assert_eq!(
        pg_case[1].target_sql.as_deref(),
        Some("ALTER TABLE \"public\".\"orders\" ALTER COLUMN \"Foo\" TYPE INTEGER")
    );
}

#[test]
fn fixes_mysql_alter_defaults_newline_alter_pg_safe_using_and_quote_aware_rename_table() {
    // 1. MySQL ALTER default aligns CURRENT_TIMESTAMP(fsp) with mapped type and strips literal defaults on TEXT/BLOB/JSON
    let def_policy = DdlPolicyConfig {
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };
    let mysql_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` \
         ADD COLUMN `ts` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), \
         ADD COLUMN `body` TEXT NULL DEFAULT 'abc'",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &def_policy,
        Some(3),
    );
    assert_eq!(mysql_ops.len(), 2, "ops={:?}", mysql_ops);
    assert_eq!(
        mysql_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` ADD COLUMN `ts` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)")
    );
    assert_eq!(
        mysql_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` ADD COLUMN `body` TEXT NULL")
    );

    // 2. Unparsed ALTER with newline/tab after ALTER still classifies as UnparsedAlter
    let nl_unparsed = translate_mysql_ddl(
        "ALTER\nTABLE `ec`.`orders` EXCHANGE PARTITION `p1` WITH TABLE `ec`.`orders_old`",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &def_policy,
        None,
    );
    assert_eq!(nl_unparsed.len(), 1);
    assert_eq!(nl_unparsed[0].kind, DdlEventKind::UnparsedAlter);

    // 3. build_pg_safe_using_alter_sql uses to_json for json, to_jsonb for jsonb, and supports escaped "" in quoted idents
    let json_using = crate::build_pg_safe_using_alter_sql(
        r#"ALTER TABLE "public"."t" ALTER COLUMN "my""col" TYPE JSON"#,
    )
    .expect("json using sql");
    assert!(json_using.contains(r#"to_json("my""col"::text)"#), "sql={}", json_using);
    assert!(!json_using.contains("to_jsonb"), "sql={}", json_using);

    let jsonb_using = crate::build_pg_safe_using_alter_sql(
        r#"ALTER TABLE "public"."t" ALTER COLUMN "my""col" TYPE JSONB"#,
    )
    .expect("jsonb using sql");
    assert!(jsonb_using.contains(r#"to_jsonb("my""col"::text)"#), "sql={}", jsonb_using);

    // 4. Mid-statement comments + quote-aware RENAME TABLE parsing (commas, dots, TO, doubled backticks in idents)
    let ren_policy = DdlPolicyConfig {
        rename_table: DdlAction::AutoApply,
        ..Default::default()
    };
    let commented_rename = translate_mysql_ddl(
        "RENAME /* mid comment */ TABLE `db.1`.`a,b` /* c2 */ TO `db.2`.`c TO d`, `t``1` TO `t``2`;",
        "def_db",
        "tgt_db",
        "",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &ren_policy,
        None,
    );
    assert_eq!(commented_rename.len(), 2, "ops={:?}", commented_rename);
    assert_eq!(commented_rename[0].kind, DdlEventKind::RenameTable);
    assert_eq!(commented_rename[0].source_db, "db.1");
    assert_eq!(commented_rename[0].source_table, "a,b");
    assert_eq!(
        commented_rename[0].new_source_table,
        Some(("db.2".to_string(), "c TO d".to_string()))
    );
    assert_eq!(commented_rename[1].source_db, "def_db");
    assert_eq!(commented_rename[1].source_table, "t`1");
    assert_eq!(
        commented_rename[1].new_source_table,
        Some(("def_db".to_string(), "t`2".to_string()))
    );

    // 5. Column identifier literally containing backticks (`col` -> `` `col` ``) must not be stripped twice
    let bt_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` ADD COLUMN ```wrapped``` INT NULL",
        "ec",
        "tgt",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &def_policy,
        None,
    );
    assert_eq!(bt_ops.len(), 1, "ops={:?}", bt_ops);
    assert_eq!(
        bt_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"tgt\".\"orders\" ADD COLUMN \"`wrapped`\" INTEGER")
    );
}

#[test]
fn high_cor4b_fallback_create_table_rename_targets_multi_partition_and_literal_defaults() {
    let policy = DdlPolicyConfig {
        create_table: DdlAction::AutoApply,
        rename_table: DdlAction::AutoApply,
        truncate_table: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. CREATE TABLE with MySQL syntax unsupported by sqlparser (e.g. PARTITION BY HASH) still emits CreateTable
    let ct_ops = translate_mysql_ddl(
        "CREATE TABLE IF NOT EXISTS `ec`.`new_orders` (`id` BIGINT NOT NULL, `amt` DECIMAL(10, 2) UNSIGNED) PARTITION BY HASH(`id`) PARTITIONS 4",
        "ec",
        "ods",
        "",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ct_ops.len(), 1, "ct_ops={:?}", ct_ops);
    assert_eq!(ct_ops[0].kind, DdlEventKind::CreateTable);
    assert_eq!(ct_ops[0].source_db, "ec");
    assert_eq!(ct_ops[0].source_table, "new_orders");
    assert_eq!(ct_ops[0].action, DdlAction::AutoApply);

    // CREATE TEMPORARY TABLE must NOT trigger CreateTable fallback
    let tmp_ops = translate_mysql_ddl(
        "CREATE TEMPORARY TABLE `ec`.`tmp_t` (`id` INT) PARTITION BY HASH(`id`) PARTITIONS 2",
        "ec",
        "ods",
        "",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_ne!(tmp_ops[0].kind, DdlEventKind::CreateTable);

    // 2. RenameTable target SQL for ClickHouse, Snowflake, and SQL Server (both RENAME TABLE and ALTER TABLE RENAME TO)
    for (eng, expected_rename, expected_alter) in [
        (
            EngineType::Clickhouse,
            "RENAME TABLE `dw`.`orders` TO `dw`.`orders_v2`",
            "RENAME TABLE `dw`.`orders` TO `dw`.`orders_v2`",
        ),
        (
            EngineType::Snowflake,
            "ALTER TABLE \"dw\".\"orders\" RENAME TO \"dw\".\"orders_v2\"",
            "ALTER TABLE \"dw\".\"orders\" RENAME TO \"dw\".\"orders_v2\"",
        ),
        (
            EngineType::Sqlserver,
            "EXEC sp_rename N'[dw].[orders]', N'orders_v2';",
            "EXEC sp_rename N'[dw].[orders]', N'orders_v2';",
        ),
    ] {
        let r1 = translate_mysql_ddl(
            "RENAME TABLE `ec`.`orders` TO `ec`.`orders_v2`",
            "ec",
            "dw",
            "orders",
            eng,
            CaseStrategy::KeepSource,
            &policy,
            None,
        );
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].target_sql.as_deref(), Some(expected_rename), "eng={:?}", eng);

        let r2 = translate_mysql_ddl(
            "ALTER TABLE `ec`.`orders` RENAME TO `ec`.`orders_v2`",
            "ec",
            "dw",
            "orders",
            eng,
            CaseStrategy::KeepSource,
            &policy,
            None,
        );
        assert_eq!(r2.len(), 1);
        assert_eq!(r2[0].target_sql.as_deref(), Some(expected_alter), "eng={:?}", eng);
    }

    // 3. Multi-partition DROP PARTITION with trailing online DDL options merges cleanly
    let part_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` DROP PARTITION `p1`, `p2` ALGORITHM=INPLACE LOCK=NONE",
        "ec",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(part_ops.len(), 2, "part_ops={:?}", part_ops);
    assert_eq!(part_ops[0].kind, DdlEventKind::DropPartition);
    assert_eq!(part_ops[1].kind, DdlEventKind::DropPartition);
    assert!(
        part_ops[0].target_sql.as_deref().unwrap().contains("`p1`")
            && part_ops[1].target_sql.as_deref().unwrap().contains("`p2`"),
        "part_ops={:?}",
        part_ops
    );

    // 4. Literal defaults 'NULL' and 'CURRENT_TIMESTAMP' on VARCHAR, plus balanced-paren expression (1)+(2)
    let lit_ops = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` \
         ADD COLUMN `c_null` VARCHAR(16) NOT NULL DEFAULT 'NULL', \
         ADD COLUMN `c_ts` VARCHAR(32) NOT NULL DEFAULT 'CURRENT_TIMESTAMP', \
         ADD COLUMN `c_expr` INT NOT NULL DEFAULT ((1) + (2))",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(lit_ops.len(), 3, "lit_ops={:?}", lit_ops);
    assert_eq!(
        lit_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` ADD COLUMN `c_null` VARCHAR(16) NOT NULL DEFAULT 'NULL'")
    );
    assert_eq!(
        lit_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `tgt`.`orders` ADD COLUMN `c_ts` VARCHAR(32) NOT NULL DEFAULT 'CURRENT_TIMESTAMP'")
    );
    assert!(
        lit_ops[2]
            .target_sql
            .as_deref()
            .unwrap()
            .contains("DEFAULT ((1) + (2))"),
        "sql={:?}",
        lit_ops[2].target_sql
    );
}

#[test]
fn alter_table_rejects_malicious_column_type_overrides_with_error_stop() {
    use rustcdc_protocol::{NameMatchStrategy, SystemMetadataConfig, TableMappingOverride, WriteMode};
    use std::collections::BTreeMap;

    let policy = DdlPolicyConfig::default();
    let mut bad_ov = BTreeMap::new();
    bad_ov.insert("payload".to_string(), "TEXT); DROP TABLE users; --".to_string());
    let tgt_cfg = RealtimeTargetConfig {
        engine_type: EngineType::Postgres,
        data_source_id: 2,
        write_mode: WriteMode::Upsert,
        db_match_strategy: NameMatchStrategy::SameAsSource,
        custom_db_name: None,
        table_match_strategy: NameMatchStrategy::SameAsSource,
        custom_table_template: None,
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: SystemMetadataConfig::default(),
        table_overrides: vec![TableMappingOverride {
            source_db: "ec".into(),
            source_table: "orders".into(),
            target_db: None,
            target_table: None,
            where_filter: None,
            custom_primary_keys: vec![],
            column_type_overrides: bad_ov,
            excluded_columns: vec![],
            buckets: None,
            field_mappings: vec![],
            custom_sql: None,
            custom_sql_pk_column: None,
        }],
        field_mappings: vec![],
        advanced_params: BTreeMap::new(),
    };
    let ops = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`orders` ADD COLUMN `payload` TEXT NULL",
        "ec",
        "public",
        "orders",
        EngineType::Postgres,
        CaseStrategy::KeepSource,
        &policy,
        None,
        Some(&tgt_cfg),
        &[],
    );
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].action, DdlAction::ErrorStop);
    assert!(ops[0].target_sql.is_none());
}

#[test]
fn review2_unparsed_create_table_fallback_doris_pg_change_error_stop_and_mysql_add_not_null() {
    let policy_create = DdlPolicyConfig {
        create_table: DdlAction::AutoApply,
        drop_table: DdlAction::AutoApply,
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };
    // 1. Production MySQL CREATE TABLE with PARTITION BY that trips sqlparser MUST still emit CreateTable!
    let ops_ct = translate_mysql_ddl(
        "CREATE TABLE `ec`.`logs_2026` (`id` BIGINT NOT NULL, `dt` DATE NOT NULL, PRIMARY KEY (`id`,`dt`)) ENGINE=InnoDB ROW_FORMAT=DYNAMIC PARTITION BY RANGE (TO_DAYS(`dt`)) (PARTITION p0 VALUES LESS THAN (739000))",
        "ec",
        "ods",
        "",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy_create,
        None,
    );
    assert_eq!(ops_ct.len(), 1, "ops={:?}", ops_ct);
    assert_eq!(ops_ct[0].kind, DdlEventKind::CreateTable);
    assert_eq!(ops_ct[0].source_db, "ec");
    assert_eq!(ops_ct[0].source_table, "logs_2026");
    assert_eq!(ops_ct[0].action, DdlAction::AutoApply);

    // 2. Doris & Postgres CHANGE COLUMN must suppress rename_sql when modify_column_type == ErrorStop
    let policy_stop = DdlPolicyConfig {
        rename_column: DdlAction::AutoApply,
        modify_column_type: DdlAction::ErrorStop,
        ..Default::default()
    };
    for engine in [EngineType::Doris, EngineType::Postgres] {
        let ops_chg = translate_mysql_ddl(
            "ALTER TABLE `ec`.`orders` CHANGE COLUMN `amt` `total` DECIMAL(18,4) NOT NULL",
            "ec",
            "ods",
            "orders",
            engine,
            CaseStrategy::KeepSource,
            &policy_stop,
            None,
        );
        assert_eq!(ops_chg.len(), 2, "engine={:?} ops={:?}", engine, ops_chg);
        assert_eq!(ops_chg[0].kind, DdlEventKind::RenameColumn);
        assert!(
            ops_chg[0].target_sql.is_none(),
            "engine={:?} must suppress rename_sql when modify_column_type=ErrorStop, got: {:?}",
            engine,
            ops_chg[0].target_sql
        );
    }

    // 3. MySQL target ADD COLUMN NOT NULL without DEFAULT must relax to NULL to avoid strict-mode failure
    let policy_add = DdlPolicyConfig {
        add_column: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };
    let ops_add = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` ADD COLUMN `tag` VARCHAR(32) NOT NULL",
        "ec",
        "tgt",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy_add,
        None,
    );
    assert_eq!(ops_add.len(), 1);
    let sql_add = ops_add[0].target_sql.as_deref().unwrap();
    assert!(
        sql_add.contains("`tag` VARCHAR(32) NULL"),
        "MySQL target ADD COLUMN NOT NULL without DEFAULT must relax to NULL, got: {sql_add}"
    );
}

#[test]
fn review2_ddl_translator_honors_field_mappings_on_drop_modify_and_unmapped_cols() {
    use rustcdc_protocol::{
        FieldMappingItem, NameMatchStrategy, RealtimeTargetConfig, SystemMetadataConfig,
        TableMappingOverride, WriteMode,
    };
    use std::collections::BTreeMap;

    let target_cfg = RealtimeTargetConfig {
        engine_type: EngineType::Doris,
        data_source_id: 2,
        write_mode: WriteMode::Upsert,
        db_match_strategy: NameMatchStrategy::SameAsSource,
        custom_db_name: None,
        table_match_strategy: NameMatchStrategy::SameAsSource,
        custom_table_template: None,
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: SystemMetadataConfig::default(),
        table_overrides: vec![TableMappingOverride {
            source_db: "ec".into(),
            source_table: "users".into(),
            target_db: Some("ods".into()),
            target_table: Some("users".into()),
            custom_primary_keys: vec![],
            column_type_overrides: BTreeMap::new(),
            excluded_columns: vec![],
            buckets: None,
            where_filter: None,
            custom_sql: None,
            custom_sql_pk_column: None,
            field_mappings: vec![
                FieldMappingItem {
                    source_column: Some("id".into()),
                    source_type: None,
                    constant_expr: None,
                    target_column: "id".into(),
                    target_type: None,
                    transform: None,
                },
                FieldMappingItem {
                    source_column: Some("public_name".into()),
                    source_type: None,
                    constant_expr: None,
                    target_column: "display_name".into(),
                    target_type: None,
                    transform: None,
                },
            ],
        }],
        field_mappings: vec![],
        advanced_params: BTreeMap::new(),
    };
    let policy = DdlPolicyConfig {
        drop_column: DdlAction::AutoApply,
        modify_column_type: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. MODIFY COLUMN on mapped source column targets mapped target_column (`display_name`)
    let ops_mod = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`users` MODIFY COLUMN `public_name` VARCHAR(200)",
        "ec",
        "ods",
        "users",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        Some(&target_cfg),
        &[],
    );
    assert_eq!(ops_mod.len(), 1);
    let mod_sql = ops_mod[0].target_sql.as_deref().unwrap();
    assert!(
        mod_sql.contains("`display_name`"),
        "MODIFY COLUMN must target mapped target column `display_name`, got: {mod_sql}"
    );

    // 2. DROP COLUMN on unmapped source column must be Ignored (never crashes target)
    let ops_unmapped = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`users` DROP COLUMN `internal_tmp`",
        "ec",
        "ods",
        "users",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        Some(&target_cfg),
        &[],
    );
    assert_eq!(ops_unmapped.len(), 1);
    assert_eq!(ops_unmapped[0].action, DdlAction::Ignore);
    assert!(ops_unmapped[0].target_sql.is_none());

    // 3. DROP COLUMN on mapped source column targets mapped target_column (`display_name`)
    let ops_drop = translate_mysql_ddl_with_context(
        "ALTER TABLE `ec`.`users` DROP COLUMN `public_name`",
        "ec",
        "ods",
        "users",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        Some(&target_cfg),
        &[],
    );
    assert_eq!(ops_drop.len(), 1);
    assert_eq!(ops_drop[0].action, DdlAction::AutoApply);
    let drop_sql = ops_drop[0].target_sql.as_deref().unwrap();
    assert!(
        drop_sql.contains("`display_name`"),
        "DROP COLUMN must target mapped target column `display_name`, got: {drop_sql}"
    );
}

#[test]
fn doris_modify_and_change_column_preserve_null_for_existing_nullable_target_columns() {
    let policy = DdlPolicyConfig {
        modify_column_type: DdlAction::AutoApply,
        rename_column: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
    id_col.nullable = false;
    id_col.is_primary_key = true;
    let mut nullable_ext = ColumnSchema::from_raw_type("external_user_id", "varchar(256)");
    nullable_ext.nullable = true;
    let mut non_null_status = ColumnSchema::from_raw_type("status", "varchar(32)");
    non_null_status.nullable = false;
    let mut nullable_old = ColumnSchema::from_raw_type("old_ext", "varchar(128)");
    nullable_old.nullable = true;

    let target_schema = TableSchema {
        database: "app_ods".into(),
        table: "auth_external_identity".into(),
        columns: vec![id_col, nullable_ext, non_null_status, nullable_old],
        primary_keys: vec!["id".into()],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };

    // 1. Doris MODIFY COLUMN nullable -> NOT NULL must keep NULL while still widening VARCHAR
    let ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `app_src`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(256) NOT NULL",
        "app_src",
        "app_ods",
        "auth_external_identity",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(ops.len(), 1);
    assert_eq!(
        ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(1024) NULL")
    );

    // 2. Doris CHANGE COLUMN on existing nullable column with no Doris default keeps NULL,
    // preserves COMMENT, and omits MySQL's newly added DEFAULT (Doris forbids changing default on MODIFY)
    let chg_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `app_src`.`auth_external_identity` CHANGE COLUMN `old_ext` `new_ext` VARCHAR(256) NOT NULL DEFAULT 'u0' COMMENT '外部ID'",
        "app_src",
        "app_ods",
        "auth_external_identity",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(chg_ops.len(), 2);
    assert_eq!(
        chg_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `new_ext` VARCHAR(1024) NULL COMMENT \"外部ID\"")
    );

    // 3. Existing NOT NULL column and KEY column on Doris still preserve NOT NULL
    let non_null_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `app_src`.`auth_external_identity` MODIFY COLUMN `status` VARCHAR(64) NOT NULL",
        "app_src",
        "app_ods",
        "auth_external_identity",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        non_null_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `status` VARCHAR(256) NOT NULL")
    );

    // 4. MySQL target engine still allows NULL -> NOT NULL tightening
    let mysql_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `app_src`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(256) NOT NULL",
        "app_src",
        "app_ods",
        "auth_external_identity",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        mysql_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `app_ods`.`auth_external_identity` MODIFY COLUMN `external_user_id` VARCHAR(256) NOT NULL")
    );
}

#[test]
fn doris_modify_column_widening_only_duplicate_key_and_default_preservation() {
    let policy = DdlPolicyConfig {
        modify_column_type: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    let mut dup_k = ColumnSchema::from_raw_type("tenant_code", "varchar(256)");
    dup_k.is_doris_key = true;
    dup_k.nullable = true;

    let mut wide_vc = ColumnSchema::from_raw_type("title", "varchar(1024)");
    wide_vc.nullable = true;
    wide_vc.default_value = Some("INIT".into());

    let mut str_col = ColumnSchema::from_raw_type("body", "string");
    str_col.nullable = true;

    let mut big_col = ColumnSchema::from_raw_type("seq_no", "bigint");
    big_col.nullable = false;
    big_col.default_value = Some("0".into());

    let mut dbl_col = ColumnSchema::from_raw_type("ratio", "double");
    dbl_col.nullable = true;

    let mut dt_col = ColumnSchema::from_raw_type("event_ts", "datetime(6)");
    dt_col.nullable = true;

    let mut dec_col = ColumnSchema::from_raw_type("amount", "decimalv3(20, 4)");
    dec_col.nullable = true;

    let target_schema = TableSchema {
        database: "ods".into(),
        table: "events".into(),
        columns: vec![dup_k, wide_vc, str_col, big_col, dbl_col, dt_col, dec_col],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("DUPLICATE".into()),
    };

    // 1. Nullable DUPLICATE KEY column emits KEY keyword while preserving NULL
    let dup_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`events` MODIFY COLUMN `tenant_code` VARCHAR(256) NOT NULL",
        "src",
        "ods",
        "events",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        dup_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `tenant_code` VARCHAR(1024) KEY NULL")
    );

    // 2. Shortening VARCHAR + changing DEFAULT preserves wider VARCHAR(1024) and existing Doris DEFAULT "INIT"
    let vc_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`events` MODIFY COLUMN `title` VARCHAR(64) NOT NULL DEFAULT 'NEW' COMMENT '标题'",
        "src",
        "ods",
        "events",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        vc_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `title` VARCHAR(1024) NULL DEFAULT \"INIT\" COMMENT \"标题\"")
    );

    // 3. STRING -> VARCHAR stays STRING (and never emits DEFAULT on STRING)
    let str_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`events` MODIFY COLUMN `body` VARCHAR(200) NULL DEFAULT 'x'",
        "src",
        "ods",
        "events",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        str_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `body` STRING NULL")
    );

    // 4. Narrowing BIGINT -> INT keeps BIGINT and preserves existing Doris DEFAULT "0"
    let int_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`events` MODIFY COLUMN `seq_no` INT NOT NULL DEFAULT 99",
        "src",
        "ods",
        "events",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(
        int_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `seq_no` BIGINT NOT NULL DEFAULT \"0\"")
    );

    // 5. DOUBLE -> FLOAT, DATETIME(6) -> DATETIME, DECIMALV3(20,4) -> DECIMAL(10,2) all keep wider Doris types
    let multi_ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`events` MODIFY COLUMN `ratio` FLOAT NULL, MODIFY COLUMN `event_ts` DATETIME NULL, MODIFY COLUMN `amount` DECIMAL(10, 2) NULL",
        "src",
        "ods",
        "events",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(multi_ops.len(), 3);
    assert_eq!(
        multi_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `ratio` DOUBLE NULL")
    );
    assert_eq!(
        multi_ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `event_ts` DATETIME(6) NULL")
    );
    assert_eq!(
        multi_ops[2].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`events` MODIFY COLUMN `amount` DECIMALV3(20, 4) NULL")
    );

    // 6. Doris RENAME COLUMN target-name-in-use error and `cannot change` wording are classified cleanly
    assert_eq!(
        evaluate_ddl_error(
            DdlErrorPolicy::IgnoreIfConsistent,
            "errCode = 2, detailMessage = Column name[create_by] is already used"
        ),
        DdlErrorDecision::Ignore
    );
    assert_eq!(
        evaluate_ddl_error(
            DdlErrorPolicy::IgnoreIfCompatible,
            "errCode = 2, detailMessage = Cannot change from nullable to non-nullable"
        ),
        DdlErrorDecision::Ignore
    );
}

#[test]
fn evaluate_ddl_error_and_missing_object_detection_ignore_alter_table_sql_wrappers() {
    // 1. Doris DROP COLUMN error wrapped with `Doris SQL failed: ALTER TABLE ...`
    // must NOT be misclassified as missing table.
    let prod_doris_drop = "Doris SQL failed: ALTER TABLE `ods_dw`.`customer_flow_item` DROP COLUMN `target_user_id`: Server error: `ERROR HY000 (1105): errCode = 2, detailMessage = Column does not exists: target_user_id': ERROR HY000 (1105): errCode = 2, detailMessage = Column does not exists: target_user_id";
    assert!(!is_missing_table_error(&prod_doris_drop.to_ascii_lowercase()));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, prod_doris_drop),
        DdlErrorDecision::Ignore
    );

    // 2. Column/partition errors mentioning `in table` or PostgreSQL `of relation` or SQLite `no such column`
    for idempotent_wrapped in [
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: errCode = 2, detailMessage = Column 'c1' does not exist in table 't1'",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP PARTITION `p202601`: Error in list of partitions to DROP: partition 'p202601' does not exist",
        "PostgreSQL execute_ddl failed: ALTER TABLE \"public\".\"t1\" DROP COLUMN \"c1\": db error: ERROR: column \"c1\" of relation \"t1\" does not exist",
        "RustSQL execute_ddl 失败: ALTER TABLE \"t1\" DROP COLUMN \"c1\": no such column: c1",
        "MySQL SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Can't DROP COLUMN `c1`; check that it exists",
    ] {
        let low = idempotent_wrapped.to_ascii_lowercase();
        assert!(
            !is_missing_table_error(&low),
            "must NOT misclassify column/partition error as missing table: {}",
            idempotent_wrapped
        );
        assert!(
            !is_missing_database_or_schema_error(&low),
            "must NOT misclassify as missing db/schema: {}",
            idempotent_wrapped
        );
        assert_eq!(
            evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, idempotent_wrapped),
            DdlErrorDecision::Ignore,
            "expected Ignore for IgnoreIfConsistent: {}",
            idempotent_wrapped
        );
    }

    // 3. Real missing table / database / schema errors MUST still be detected and fail fast
    for missing_tbl in [
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Table 'ods.t1' doesn't exist",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: errCode = 2, detailMessage = Table[t1] does not exist",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: errCode = 2, detailMessage = Table name[t1] not exist",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: errCode = 2, detailMessage = Table 't1' is not exist",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Table does not exist: t1",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Table `ods`.`t1` does not exist",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Unknown table 't1'",
        "Doris SQL failed: ALTER TABLE `ods`.`t1` DROP COLUMN `c1`: Failed to find table 't1'",
        "PostgreSQL execute_ddl failed: ALTER TABLE \"public\".\"t1\" DROP COLUMN \"c1\": db error: ERROR: relation \"public\".\"t1\" does not exist",
        "RustSQL execute_ddl 失败: ALTER TABLE \"t1\" DROP COLUMN \"c1\": no such table: t1",
    ] {
        assert!(
            is_missing_table_error(&missing_tbl.to_ascii_lowercase()),
            "expected missing table: {}",
            missing_tbl
        );
        assert_eq!(
            evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, missing_tbl),
            DdlErrorDecision::Fail,
            "missing table must Fail IgnoreIfConsistent: {}",
            missing_tbl
        );
        assert_eq!(
            evaluate_ddl_error(DdlErrorPolicy::IgnoreIfCompatible, missing_tbl),
            DdlErrorDecision::Fail,
            "missing table must Fail IgnoreIfCompatible: {}",
            missing_tbl
        );
    }

    for missing_db in [
        "Unknown database 'ods'",
        "Database 'ods' does not exist",
        "Database[ods] not exist",
        "Database name[ods] does not exist",
        "ERROR: schema \"ods\" does not exist",
        "Unknown schema 'ods'",
        "Failed to find database 'ods'",
    ] {
        assert!(
            is_missing_database_or_schema_error(&missing_db.to_ascii_lowercase()),
            "expected missing db/schema: {}",
            missing_db
        );
        assert_eq!(
            evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, missing_db),
            DdlErrorDecision::Fail
        );
    }

    // 4. Non-missing table messages must not trigger false positives
    assert!(!is_missing_table_error(
        "table[t1]'s state(schema_change) is not normal"
    ));
    assert!(!is_missing_table_error("table 'ods.t1' already exists"));
    assert!(!is_missing_table_error(
        "doris sql failed: alter table `ods`.`t1` drop column `table_status`: column does not exists: table_status"
    ));

    // 5. `is_table_already_exists_error` rejects poisoned SQL comments while matching real table-exists errors
    let poisoned_comment = "Doris SQL failed: ALTER TABLE `ods`.`t1` ADD COLUMN `c1` VARCHAR(64) COMMENT 'already exists': Syntax error near line 1";
    assert!(!is_table_already_exists_error(&poisoned_comment.to_ascii_lowercase()));
    assert_eq!(
        evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, poisoned_comment),
        DdlErrorDecision::Fail
    );
    for already_tbl in [
        "Table 'ods.t1' already exists",
        "errCode = 2, detailMessage = Table[t1] already exist",
        "ERROR: relation \"public.t1\" already exists",
    ] {
        assert!(
            is_table_already_exists_error(&already_tbl.to_ascii_lowercase()),
            "expected table already exists: {}",
            already_tbl
        );
        assert_eq!(
            evaluate_ddl_error(DdlErrorPolicy::IgnoreIfConsistent, already_tbl),
            DdlErrorDecision::Ignore
        );
    }
}

#[test]
fn parses_mysql_create_table_point_in_time_schema_accurately_and_rejects_non_static_forms() {
    // 1. Standard Alembic MySQL CREATE TABLE DDL
    let alembic_ddl = r#"
        CREATE TABLE `customer_flow_item` (
            `id` int NOT NULL AUTO_INCREMENT,
            `run_id` int NOT NULL,
            `rule_id` int NOT NULL,
            `row_index` int NOT NULL,
            `customer_id` bigint DEFAULT NULL,
            `target_pool_id` int DEFAULT NULL,
            `target_user_id` int DEFAULT NULL,
            `quota_record_id` bigint DEFAULT NULL,
            `row_data_json` json NOT NULL,
            `request_path` varchar(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL,
            `status` varchar(32) NOT NULL DEFAULT 'pending',
            `created_at` datetime DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (`id`),
            KEY `ix_cf_item_run_status` (`run_id`,`status`) USING BTREE,
            CONSTRAINT `fk_item_run` FOREIGN KEY (`run_id`) REFERENCES `customer_flow_run` (`id`) ON DELETE CASCADE
        ) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='客资流转明细'
    "#;
    let mut parsed = parse_mysql_create_table_schema(alembic_ddl, "app_db")
        .expect("must parse standard Alembic CREATE TABLE");
    assert_eq!(parsed.database, "app_db");
    assert_eq!(parsed.table, "customer_flow_item");
    assert_eq!(parsed.comment.as_deref(), Some("客资流转明细"));
    assert_eq!(parsed.table_model.as_deref(), Some("MYSQL"));
    assert_eq!(parsed.columns.len(), 12);
    assert_eq!(parsed.primary_keys, vec!["id"]);
    assert!(parsed.columns[0].is_primary_key);
    assert_eq!(parsed.columns[0].pk_ordinal, Some(1));
    assert!(parsed.columns[0].auto_increment);
    assert!(!parsed.columns[0].nullable);
    assert_eq!(parsed.columns[6].name, "target_user_id");
    assert!(parsed.columns[6].nullable);
    assert_eq!(parsed.columns[7].name, "quota_record_id");
    assert_eq!(parsed.columns[10].default_value.as_deref(), Some("pending"));
    assert_eq!(
        parsed.columns[11].default_value.as_deref(),
        Some("CURRENT_TIMESTAMP")
    );

    // Subsequent point-in-time ALTER TABLE DROP COLUMN evolves the parsed schema cleanly
    assert!(evolve_source_schema_from_mysql_ddl(
        &mut parsed,
        "ALTER TABLE `customer_flow_item` DROP COLUMN `target_user_id`",
        "app_db"
    ));
    assert_eq!(parsed.columns.len(), 11);
    assert!(parsed.column("target_user_id").is_none());
    assert!(parsed.column("quota_record_id").is_some());

    // 2. Complex MySQL features: composite PK order, quoted keyword columns, inline & table UKs,
    // functional UK discarded, virtual & stored generated columns, BIT literal, ON UPDATE,
    // UNSIGNED ZEROFILL, INVISIBLE, SRID, and PARTITION BY with partition-level comments.
    let complex_ddl = r#"
        /* lead comment */
        CREATE TABLE IF NOT EXISTS `shop`.`orders_v2` (
            `id` BIGINT(20) UNSIGNED ZEROFILL NOT NULL,
            `tenant_id` INT NOT NULL,
            `key` VARCHAR(64) NOT NULL UNIQUE COMMENT 'quoted keyword col',
            `primary` BIT(1) NOT NULL DEFAULT b'1',
            `email` VARCHAR(128) NULL INVISIBLE,
            `email_lower` VARCHAR(128) GENERATED ALWAYS AS (lower(`email`)) VIRTUAL,
            `amount_cents` BIGINT GENERATED ALWAYS AS (`id` * 100) STORED,
            `updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
            PRIMARY KEY (`tenant_id`, `id`),
            UNIQUE KEY `uk_code` (`tenant_id`, `key`(32) DESC),
            UNIQUE KEY `uk_virtual` (`email_lower`),
            UNIQUE KEY `uk_func` ((lower(`email`))),
            FULLTEXT KEY `ft_email` (`email`) WITH PARSER ngram,
            CHECK (`tenant_id` > 0)
        ) ENGINE=InnoDB COMMENT = '订单主表'
        PARTITION BY RANGE (`tenant_id`) (
            PARTITION p0 VALUES LESS THAN (100) COMMENT = 'partition comment must not win'
        );
    "#;
    let c = parse_mysql_create_table_schema(complex_ddl, "default_db")
        .expect("must parse complex MySQL CREATE TABLE");
    assert_eq!(c.database, "shop");
    assert_eq!(c.table, "orders_v2");
    assert_eq!(c.comment.as_deref(), Some("订单主表"));
    assert_eq!(c.columns.len(), 8);
    assert_eq!(c.primary_keys, vec!["tenant_id", "id"]);
    assert_eq!(c.column("tenant_id").unwrap().pk_ordinal, Some(1));
    assert_eq!(c.column("id").unwrap().pk_ordinal, Some(2));
    assert!(c.column("id").unwrap().is_unsigned);
    assert_eq!(c.column("key").unwrap().comment.as_deref(), Some("quoted keyword col"));
    assert_eq!(c.column("primary").unwrap().default_value.as_deref(), Some("b'1'"));
    assert!(c.column("email_lower").unwrap().is_generated);
    assert!(c.column("email_lower").unwrap().is_virtual_generated);
    assert!(c.column("amount_cents").unwrap().is_generated);
    assert!(!c.column("amount_cents").unwrap().is_virtual_generated);
    assert!(c
        .column("updated_at")
        .unwrap()
        .default_value
        .as_deref()
        .is_some_and(|d| d.to_ascii_uppercase().contains("ON UPDATE CURRENT_TIMESTAMP")));
    // Inline UNIQUE (`key`) + valid table UNIQUE (`tenant_id`, `key`) kept; virtual & functional UKs dropped
    assert_eq!(
        c.unique_keys,
        vec![
            vec!["key".to_string()],
            vec!["tenant_id".to_string(), "key".to_string()]
        ]
    );

    // 3. Inline PRIMARY KEY works when no table-level PRIMARY KEY exists
    let inline_pk = parse_mysql_create_table_schema(
        "CREATE TABLE `kv` (`k` VARCHAR(32) PRIMARY KEY, `v` TEXT)",
        "app",
    )
    .expect("must parse inline PK");
    assert_eq!(inline_pk.primary_keys, vec!["k"]);
    assert!(!inline_pk.columns[0].nullable);
    assert_eq!(inline_pk.columns[0].pk_ordinal, Some(1));

    // 4. Non-static / temporary / CTAS / LIKE forms MUST return None (fallback to introspection)
    for non_static in [
        "CREATE TEMPORARY TABLE `tmp_1` (`id` INT)",
        "CREATE /*!40101 TEMPORARY */ TABLE `tmp_2` (`id` INT)",
        "CREATE TABLE `t_copy` LIKE `t_orig`",
        "CREATE TABLE `t_ctas` AS SELECT * FROM `t_orig`",
        "CREATE TABLE `t_ctas2` (`id` INT) AS SELECT `id`, `extra` FROM `t_orig`",
        "CREATE TABLE `t_ctas3` (`id` INT) SELECT `id`, `extra` FROM `t_orig`",
        "CREATE TABLE `t_empty` ()",
        "CREATE DATABASE `new_db`",
    ] {
        assert!(
            parse_mysql_create_table_schema(non_static, "app").is_none(),
            "must return None for non-static CREATE TABLE: {}",
            non_static
        );
    }
}

#[test]
fn translates_ddl_targeting_rustsql_with_sqlite_constraints() {
    let policy = DdlPolicyConfig {
        add_column: DdlAction::AutoApply,
        drop_column: DdlAction::AutoApply,
        rename_column: DdlAction::AutoApply,
        rename_table: DdlAction::AutoApply,
        modify_column_type: DdlAction::AutoApply,
        drop_table: DdlAction::AutoApply,
        truncate_table: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // ADD COLUMN -> SQLite double-quoted target with mapped type
    let add_ops = translate_mysql_ddl(
        "ALTER TABLE `shop`.`orders` ADD COLUMN `remark` VARCHAR(128) NULL",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(add_ops.len(), 1);
    assert_eq!(add_ops[0].kind, DdlEventKind::AddColumn);
    assert_eq!(
        add_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"analytics\".\"orders\" ADD COLUMN \"remark\" VARCHAR(128)")
    );

    // DROP COLUMN & RENAME COLUMN
    let drop_ops = translate_mysql_ddl(
        "ALTER TABLE `shop`.`orders` DROP COLUMN `remark`",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(
        drop_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"analytics\".\"orders\" DROP COLUMN \"remark\"")
    );

    let ren_col_ops = translate_mysql_ddl(
        "ALTER TABLE `shop`.`orders` RENAME COLUMN `note` TO `memo`",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(
        ren_col_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"analytics\".\"orders\" RENAME COLUMN \"note\" TO \"memo\"")
    );

    // Same-DB RENAME TABLE succeeds; cross-DB RENAME TABLE fails fast with ErrorStop
    let ren_tbl_ops = translate_mysql_ddl(
        "RENAME TABLE `shop`.`orders` TO `shop`.`orders_v2`",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ren_tbl_ops[0].action, DdlAction::AutoApply);
    assert_eq!(
        ren_tbl_ops[0].target_sql.as_deref(),
        Some("ALTER TABLE \"analytics\".\"orders\" RENAME TO \"orders_v2\"")
    );

    let same_as_source_cfg = RealtimeTargetConfig {
        engine_type: EngineType::Rustsql,
        data_source_id: 2,
        write_mode: rustcdc_protocol::WriteMode::Upsert,
        db_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
        custom_db_name: None,
        table_match_strategy: rustcdc_protocol::NameMatchStrategy::SameAsSource,
        custom_table_template: None,
        case_strategy: CaseStrategy::KeepSource,
        system_metadata: rustcdc_protocol::SystemMetadataConfig::default(),
        table_overrides: vec![],
        field_mappings: vec![],
        advanced_params: std::collections::BTreeMap::new(),
    };
    let cross_db_ren = translate_mysql_ddl_with_context(
        "RENAME TABLE `shop`.`orders` TO `archive`.`orders_v2`",
        "shop",
        "shop",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        Some(&same_as_source_cfg),
        &[],
    );
    assert_eq!(cross_db_ren[0].action, DdlAction::ErrorStop);
    assert!(cross_db_ren[0].target_sql.is_none());
    assert!(cross_db_ren[0].description.contains("FATAL_POLICY_ERROR"));

    // MODIFY COLUMN in SQLite cannot alter column type in-place: AutoApply escalates to ErrorStop,
    // while explicit Ignore policy is respected.
    let mod_ops = translate_mysql_ddl(
        "ALTER TABLE `shop`.`orders` MODIFY COLUMN `amount` DECIMAL(18, 4) NULL",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(mod_ops[0].action, DdlAction::ErrorStop);
    assert!(mod_ops[0].target_sql.is_none());

    let ignore_mod_policy = DdlPolicyConfig {
        modify_column_type: DdlAction::Ignore,
        ..policy
    };
    let mod_ign = translate_mysql_ddl(
        "ALTER TABLE `shop`.`orders` MODIFY COLUMN `amount` DECIMAL(18, 4) NULL",
        "shop",
        "analytics",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &ignore_mod_policy,
        None,
    );
    assert_eq!(mod_ign[0].action, DdlAction::Ignore);
}

#[test]
fn translates_rustsql_sqlite_source_ddl_to_mysql_and_doris() {
    let policy = DdlPolicyConfig {
        add_column: DdlAction::AutoApply,
        drop_column: DdlAction::AutoApply,
        rename_column: DdlAction::AutoApply,
        rename_table: DdlAction::AutoApply,
        drop_table: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. RustSQL ADD COLUMN TEXT with literal default -> MySQL LONGTEXT WITHOUT illegal literal DEFAULT
    let add_text = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"ALTER TABLE "orders" ADD COLUMN "remark" TEXT NOT NULL DEFAULT 'pending'"#,
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(add_text.len(), 1);
    assert_eq!(add_text[0].kind, DdlEventKind::AddColumn);
    assert_eq!(
        add_text[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` ADD COLUMN `remark` LONGTEXT NULL")
    );

    // 2. RustSQL ADD COLUMN BOOLEAN DEFAULT true -> MySQL TINYINT(1) DEFAULT '1'
    let add_bool = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"ALTER TABLE "orders" ADD COLUMN "is_vip" BOOLEAN NOT NULL DEFAULT true"#,
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(
        add_bool[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` ADD COLUMN `is_vip` TINYINT(1) NOT NULL DEFAULT '1'")
    );

    // 3. RustSQL ADD COLUMN INTEGER -> MySQL BIGINT & Doris BIGINT
    let add_int_mysql = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        "ALTER TABLE orders ADD COLUMN qty INTEGER DEFAULT 0",
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(
        add_int_mysql[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` ADD COLUMN `qty` BIGINT NULL DEFAULT '0'")
    );
    let add_int_doris = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        "ALTER TABLE orders ADD COLUMN qty INTEGER",
        "default",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(
        add_int_doris[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` ADD COLUMN `qty` BIGINT NULL")
    );

    // 4. RustSQL RENAME COLUMN, DROP COLUMN, RENAME TABLE, DROP TABLE -> MySQL
    let ren_col = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"ALTER TABLE "orders" RENAME COLUMN "remark" TO "memo""#,
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(
        ren_col[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` RENAME COLUMN `remark` TO `memo`")
    );

    let drop_col = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"ALTER TABLE "orders" DROP COLUMN "memo""#,
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(
        drop_col[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` DROP COLUMN `memo`")
    );

    let ren_tbl = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"ALTER TABLE "orders" RENAME TO "orders_v2""#,
        "default",
        "sync_mysql",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(ren_tbl[0].kind, DdlEventKind::RenameTable);
    assert_eq!(
        ren_tbl[0].target_sql.as_deref(),
        Some("ALTER TABLE `sync_mysql`.`orders` RENAME TO `sync_mysql`.`orders_v2`")
    );

    let drop_tbl = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        r#"DROP TABLE IF EXISTS "orders_v2""#,
        "default",
        "sync_mysql",
        "orders_v2",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(drop_tbl[0].kind, DdlEventKind::DropTable);
    assert_eq!(
        drop_tbl[0].target_sql.as_deref(),
        Some("DROP TABLE IF EXISTS `sync_mysql`.`orders_v2`")
    );
}

#[test]
fn doris_modify_column_widens_decimal_superset_datetime_to_date_and_char_to_varchar() {
    let policy = DdlPolicyConfig {
        modify_column_type: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    let mut dec_cross_scale = ColumnSchema::from_raw_type("price", "decimalv3(10, 2)");
    dec_cross_scale.nullable = true;
    let mut dec_cross_int = ColumnSchema::from_raw_type("qty", "decimalv3(10, 4)");
    dec_cross_int.nullable = true;
    let mut dec_overflow = ColumnSchema::from_raw_type("huge_dec", "decimalv3(36, 2)");
    dec_overflow.nullable = true;
    let mut dt_col = ColumnSchema::from_raw_type("biz_time", "datetimev2(3)");
    dt_col.nullable = true;
    let mut dt0_col = ColumnSchema::from_raw_type("plain_time", "datetime");
    dt0_col.nullable = true;
    let mut char_col = ColumnSchema::from_raw_type("code", "char(40)");
    char_col.nullable = true;

    let target_schema = TableSchema {
        database: "ods".into(),
        table: "orders".into(),
        columns: vec![
            dec_cross_scale,
            dec_cross_int,
            dec_overflow,
            dt_col,
            dt0_col,
            char_col,
        ],
        primary_keys: vec![],
        unique_keys: vec![],
        comment: None,
        table_model: Some("UNIQUE".into()),
    };

    let ops = translate_mysql_ddl_with_target_schema(
        "ALTER TABLE `src`.`orders` \
         MODIFY COLUMN `price` DECIMAL(10, 4) NULL, \
         MODIFY COLUMN `qty` DECIMAL(12, 2) NULL, \
         MODIFY COLUMN `huge_dec` DECIMAL(36, 6) NULL, \
         MODIFY COLUMN `biz_time` DATE NULL, \
         MODIFY COLUMN `plain_time` DATE NULL, \
         MODIFY COLUMN `code` VARCHAR(4) NULL",
        "src",
        "ods",
        "orders",
        EngineType::Doris,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &target_schema.primary_keys,
        Some(&target_schema),
    );
    assert_eq!(ops.len(), 6);
    assert_eq!(
        ops[0].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `price` DECIMALV3(12, 4) NULL")
    );
    assert_eq!(
        ops[1].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `qty` DECIMALV3(14, 4) NULL")
    );
    assert_eq!(
        ops[2].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `huge_dec` DECIMALV3(36, 6) NULL")
    );
    assert_eq!(
        ops[3].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `biz_time` DATETIME(3) NULL")
    );
    assert_eq!(
        ops[4].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `plain_time` DATETIME NULL")
    );
    assert_eq!(
        ops[5].target_sql.as_deref(),
        Some("ALTER TABLE `ods`.`orders` MODIFY COLUMN `code` VARCHAR(40) NULL")
    );
}

#[test]
fn create_table_comment_backslash_multibyte_utf8_does_not_panic() {
    let ddl = "CREATE TABLE `shop`.`t_utf8` (`id` INT NOT NULL PRIMARY KEY) COMMENT='路径\\中文说明'";
    let schema = parse_mysql_create_table_schema(ddl, "shop")
        .expect("must parse CREATE TABLE with backslash + multibyte UTF-8 comment without panic");
    assert_eq!(schema.comment.as_deref(), Some("路径中文说明"));
}

#[test]
fn ast_path_ignores_create_and_drop_temporary_table() {
    let policy = DdlPolicyConfig {
        create_table: DdlAction::AutoApply,
        drop_table: DdlAction::AutoApply,
        ..Default::default()
    };

    let create_ops = translate_mysql_ddl(
        "CREATE TEMPORARY TABLE `ec`.`tmp_calc` (`id` INT NOT NULL)",
        "ec",
        "ods",
        "tmp_calc",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(create_ops.len(), 1);
    assert_eq!(create_ops[0].kind, DdlEventKind::Other);
    assert_eq!(create_ops[0].action, DdlAction::Ignore);
    assert_eq!(create_ops[0].target_sql, None);

    let drop_ops = translate_mysql_ddl(
        "DROP TEMPORARY TABLE IF EXISTS `ec`.`tmp_calc`",
        "ec",
        "ods",
        "tmp_calc",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(drop_ops.len(), 1);
    assert_eq!(drop_ops[0].kind, DdlEventKind::Other);
    assert_eq!(drop_ops[0].action, DdlAction::Ignore);
    assert_eq!(drop_ops[0].target_sql, None);
}

#[test]
fn rustsql_target_translates_truncate_table_to_delete_from() {
    let policy = DdlPolicyConfig {
        truncate_table: DdlAction::AutoApply,
        ..Default::default()
    };
    let ops = translate_mysql_ddl(
        "TRUNCATE TABLE `ec`.`orders`",
        "ec",
        "ods",
        "orders",
        EngineType::Rustsql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, DdlEventKind::TruncateTable);
    assert_eq!(ops[0].target_sql.as_deref(), Some("DELETE FROM \"ods\".\"orders\""));
}

#[test]
fn alter_preserves_on_update_auto_increment_drops_non_mysql_expr_defaults_and_preserves_paren_expr_idents()
{
    let policy = DdlPolicyConfig {
        modify_column_type: DdlAction::AutoApply,
        rename_column: DdlAction::AutoApply,
        sync_default_value: DdlAction::AutoApply,
        ..Default::default()
    };

    // 1. MODIFY COLUMN preserves ON UPDATE and AUTO_INCREMENT on MySQL target
    let ops_mod = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` MODIFY COLUMN `updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3), MODIFY COLUMN `id` BIGINT NOT NULL AUTO_INCREMENT",
        "ec",
        "ods",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops_mod.len(), 2);
    let sql0 = ops_mod[0].target_sql.as_deref().unwrap_or("");
    assert!(
        sql0.contains("ON UPDATE CURRENT_TIMESTAMP(3)"),
        "MODIFY COLUMN must preserve ON UPDATE: {}",
        sql0
    );
    let sql1 = ops_mod[1].target_sql.as_deref().unwrap_or("");
    assert!(
        sql1.contains("AUTO_INCREMENT"),
        "MODIFY COLUMN must preserve AUTO_INCREMENT: {}",
        sql1
    );

    // 2. CHANGE COLUMN preserves ON UPDATE and AUTO_INCREMENT on MySQL target
    let ops_chg = translate_mysql_ddl(
        "ALTER TABLE `ec`.`orders` CHANGE COLUMN `upd_ts` `updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3), CHANGE COLUMN `oid` `id` BIGINT NOT NULL AUTO_INCREMENT",
        "ec",
        "ods",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
    );
    assert_eq!(ops_chg.len(), 2);
    assert!(
        ops_chg[0]
            .target_sql
            .as_deref()
            .unwrap_or("")
            .contains("ON UPDATE CURRENT_TIMESTAMP(3)"),
        "CHANGE COLUMN must preserve ON UPDATE: {:?}",
        ops_chg[0].target_sql
    );
    assert!(
        ops_chg[1]
            .target_sql
            .as_deref()
            .unwrap_or("")
            .contains("AUTO_INCREMENT"),
        "CHANGE COLUMN must preserve AUTO_INCREMENT: {:?}",
        ops_chg[1].target_sql
    );

    // 3. RustSQL (SQLite) ADD COLUMN with SQLite expression default drops incompatible expr for MySQL target
    let ops_rs = translate_ddl_with_source_engine(
        EngineType::Rustsql,
        "ALTER TABLE \"ec\".\"orders\" ADD COLUMN \"ts\" TEXT DEFAULT (strftime('%s','now'))",
        "ec",
        "ods",
        "orders",
        EngineType::Mysql,
        CaseStrategy::KeepSource,
        &policy,
        None,
        None,
        &[],
        None,
    );
    assert_eq!(ops_rs.len(), 1);
    let rs_sql = ops_rs[0].target_sql.as_deref().unwrap_or("");
    assert!(
        !rs_sql.contains("strftime"),
        "SQLite expression default must not leak into MySQL ALTER: {}",
        rs_sql
    );

    // 4. Generated/CHECK expressions referencing columns named `visible`/`storage` must not be corrupted
    let parsed = parse_mysql_create_table_schema(
        "CREATE TABLE `ec`.`items` (
            `id` BIGINT NOT NULL PRIMARY KEY,
            `visible` TINYINT NOT NULL DEFAULT 1,
            `storage` INT NOT NULL DEFAULT 0,
            `effective_qty` INT GENERATED ALWAYS AS (CASE WHEN visible = 1 THEN storage ELSE 0 END) STORED
        )",
        "ec",
    )
    .expect("CREATE TABLE with generated expression referencing visible/storage must parse");
    assert_eq!(parsed.columns.len(), 4);
    assert!(parsed.column("effective_qty").unwrap().is_generated);
}
