use crate::ddl_translator::lexer::strip_leading_sql_comments;
use crate::ddl_translator::partition_rename::try_translate_partition_ddl;
use crate::ddl_translator::{
    evaluate_ddl_error, evolve_source_schema_from_mysql_ddl, translate_mysql_ddl,
    translate_mysql_ddl_with_context, DdlErrorDecision, DdlEventKind,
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
