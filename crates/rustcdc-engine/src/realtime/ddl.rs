use super::*;

/// Formats an `anyhow::Error` with its full cause chain (`{:#}`) so outer `.with_context(...)`
/// wrappers (such as `Doris SQL failed: ALTER TABLE ...`) are preserved in diagnostics and audit logs.
pub(super) fn format_ddl_error_chain(err: &anyhow::Error) -> String {
    format!("{:#}", err)
}

fn is_sql_wrapper_context(msg: &str) -> bool {
    msg.starts_with("Doris SQL failed:")
        || msg.starts_with("Doris statement failed:")
        || msg.starts_with("MySQL SQL failed:")
        || msg.starts_with("MySQL statement failed:")
        || msg.starts_with("PostgreSQL execute_ddl failed:")
        || msg.starts_with("RustSQL execute_ddl 失败:")
}

/// Extracts the underlying database error cause chain excluding outer SQL-text wrapper contexts
/// (such as `Doris SQL failed: ALTER TABLE ...`), preventing SQL keywords, identifiers, or
/// column comments from polluting DDL error classification.
pub(crate) fn format_ddl_error_cause(err: &anyhow::Error) -> String {
    let causes: Vec<String> = err
        .chain()
        .map(|c| c.to_string())
        .filter(|s| !is_sql_wrapper_context(s))
        .collect();
    if causes.is_empty() {
        format!("{:#}", err)
    } else {
        causes.join(": ")
    }
}

/// Returns true ONLY when `src_mysql.introspect_table_schema(db, table)` explicitly confirmed
/// zero columns in `information_schema.columns` (`MySQL table {db}.{table} not found`), never
/// matching connectivity, timeout, or permission errors.
pub(super) fn is_mysql_source_table_not_found(err: &anyhow::Error, db: &str, table: &str) -> bool {
    let expected = format!("mysql table {}.{} not found", db, table).to_ascii_lowercase();
    format!("{:#}", err).to_ascii_lowercase().contains(&expected)
}

pub(super) fn is_idempotent_ddl_replay_error(kind: &DdlEventKind, err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    // Never treat auth/privilege, missing database/schema, or illegal key/all-column drops as idempotent.
    if lower.contains("access denied")
        || lower.contains("permission denied")
        || is_missing_database_or_schema_error(&lower)
        || lower.contains("can't drop key column")
        || lower.contains("cannot drop key column")
        || lower.contains("can not drop key column")
        || lower.contains("can't delete all columns")
        || lower.contains("cannot drop all columns")
    {
        return false;
    }
    let missing_table = is_missing_table_error(&lower);
    match kind {
        DdlEventKind::AddColumn => {
            !missing_table
                && (lower.contains("duplicate column")
                    || lower.contains("already exist")
                    || lower.contains("is already used")
                    || lower.contains("nothing is changed"))
        }
        DdlEventKind::DropColumn => {
            !missing_table
                && (lower.contains("can't drop")
                    || lower.contains("unknown column")
                    || lower.contains("no such column")
                    || lower.contains("does not exist")
                    || lower.contains("doesn't exist")
                    || lower.contains("not exist"))
        }
        DdlEventKind::CreateTable => lower.contains("already exist"),
        DdlEventKind::DropTable => {
            missing_table
                || lower.contains("unknown table")
                || lower.contains("does not exist")
                || lower.contains("doesn't exist")
                || lower.contains("not exist")
        }
        DdlEventKind::ModifyColumn => {
            !missing_table
                && (lower.contains("nothing is changed") || lower.contains("type is same"))
        }
        DdlEventKind::DropPartition => {
            !missing_table
                && lower.contains("partition")
                && (lower.contains("does not exist")
                    || lower.contains("doesn't exist")
                    || lower.contains("not exist"))
        }
        _ => false,
    }
}

pub(super) fn is_rename_table_replay_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    if lower.contains("access denied")
        || lower.contains("permission denied")
        || is_missing_database_or_schema_error(&lower)
    {
        return false;
    }
    is_missing_table_error(&lower)
        || lower.contains("unknown table")
        || lower.contains("does not exist")
        || lower.contains("doesn't exist")
        || lower.contains("not exist")
        || lower.contains("already exist")
}

pub(super) fn is_doris_nullable_to_not_null_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    lower.contains("nullable to non-nullable")
}

pub(super) fn is_doris_cannot_change_default_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    lower.contains("can not change default value") || lower.contains("cannot change default value")
}

pub(super) fn is_doris_add_column_default_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    lower.contains("invalid default value")
        || (lower.contains("default value") && lower.contains("not valid"))
        || lower.contains("can not have default value")
        || lower.contains("cannot have default value")
        || lower.contains("default value is not supported")
}

pub(super) fn is_doris_table_not_normal_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    (lower.contains("state") && lower.contains("is not normal"))
        || lower.contains("not in normal state")
        || lower.contains("doing schema change")
        || lower.contains("table is not normal")
}

/// Returns true when a DDL error is caused by global/infrastructure/auth/connectivity issues
/// rather than a table-specific schema or historical-data incompatibility. Such errors must NOT
/// isolate individual tables (which would cascade across all tables during an outage).
pub(crate) fn is_global_or_transient_ddl_error(err_cause: &str) -> bool {
    let lower = err_cause.to_ascii_lowercase();
    lower.contains("fencing_conflict")
        || lower.contains("local_lease_expired")
        || lower.contains("access denied")
        || lower.contains("permission denied")
        || is_missing_database_or_schema_error(&lower)
        || lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("connection closed")
        || lower.contains("channel closed")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("early eof")
        || lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("too many connections")
        || lower.contains("server has gone away")
        || lower.contains("lost connection")
        || lower.contains("failed to connect")
        || lower.contains("network unreachable")
        || lower.contains("host unreachable")
        || lower.contains("dns error")
        || lower.contains("failed to lookup address")
        || lower.contains("pool timed out")
        || lower.contains("mysql pool")
        || lower.contains("doris pool")
}

/// Determines whether a failed DDL operation should automatically isolate only the affected table
/// into `TableStage::PausedError` (keeping all other tables in the task running and alerting via
/// DDL audit + table status) rather than halting the entire realtime task.
///
/// Explicit `DdlAction::ErrorStop` policies and global/connectivity/auth/fencing errors are NEVER
/// downgraded to single-table isolation.
pub(crate) fn should_isolate_table_on_ddl_failure(
    action: DdlAction,
    source_db: &str,
    source_table: &str,
    err_cause: &str,
    err_text: &str,
) -> bool {
    if action != DdlAction::AutoApply {
        return false;
    }
    if source_db.trim().is_empty() || source_table.trim().is_empty() {
        return false;
    }
    if err_text.contains("FENCING_CONFLICT")
        || err_text.contains("LOCAL_LEASE_EXPIRED")
        || err_text.contains(FATAL_POLICY_PREFIX)
    {
        return false;
    }
    !is_global_or_transient_ddl_error(err_cause)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn isolate_table_after_ddl_failure(
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    isolation_msg: String,
    schemas: &SharedSchemas,
    buffers: &SharedBuffers,
    row_skip: &SharedRowSkip,
    checkpoint: &Arc<Mutex<CheckpointState>>,
) -> String {
    let canon_key = {
        let mut cp = checkpoint.lock().await;
        let (ck, _, _, _) = resolve_canonical_table_key(&cp, schemas, source_db, source_table);
        let pause_pos = cp
            .tables
            .get(&ck)
            .and_then(|t| t.committed_pos.clone())
            .or_else(|| cp.binlog.clone());
        let entry = cp.tables.entry(ck.clone()).or_insert_with(|| TableCheckpointState {
            source_db: source_db.to_string(),
            source_table: source_table.to_string(),
            target_db: target_db.to_string(),
            target_table: target_table.to_string(),
            stage: TableStage::PausedError,
            ..Default::default()
        });
        entry.stage = TableStage::PausedError;
        entry.last_error = Some(isolation_msg);
        if entry.paused_at_pos.is_none() {
            entry.paused_at_pos = pause_pos;
        }
        sync_row_skip_from_checkpoint(row_skip, &cp);
        ck
    };
    let mut bstate = buffers.lock().await;
    if let Some(stale) = bstate.tables.remove(&canon_key) {
        bstate.total_rows = bstate.total_rows.saturating_sub(stale.events.len());
        bstate.total_bytes = bstate.total_bytes.saturating_sub(stale.bytes);
    }
    bstate.take_deferred(&canon_key);
    sync_row_skip_from_buffers(row_skip, &bstate);
    canon_key
}

pub(super) fn is_rename_column_replay_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    if lower.contains("access denied")
        || lower.contains("permission denied")
        || is_missing_table_error(&lower)
        || is_missing_database_or_schema_error(&lower)
    {
        return false;
    }
    lower.contains("does not exist")
        || lower.contains("doesn't exist")
        || lower.contains("unknown column")
        || lower.contains("no such column")
        || lower.contains("not exist")
        || lower.contains("is already used")
        || lower.contains("already exist")
        || lower.contains("duplicate column")
}

#[derive(Debug, Clone)]
struct SqlToken {
    start: usize,
    end: usize,
    text: String,
    quoted: bool,
}

fn scan_sql_tokens(sql: &str) -> Vec<SqlToken> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            let mut text = String::new();
            while i < len {
                let qb = bytes[i];
                if qb == b'\\' && quote != b'`' {
                    i += 1;
                    if i < len {
                        let ch = sql[i..].chars().next().unwrap();
                        text.push(ch);
                        i += ch.len_utf8();
                    }
                    continue;
                }
                if qb == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        text.push(quote as char);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                let ch = sql[i..].chars().next().unwrap();
                text.push(ch);
                i += ch.len_utf8();
            }
            out.push(SqlToken {
                start,
                end: i,
                text,
                quoted: true,
            });
            continue;
        }
        if b.is_ascii_alphanumeric() || b == b'_' {
            let start = i;
            i += 1;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(SqlToken {
                start,
                end: i,
                text: sql[start..i].to_string(),
                quoted: false,
            });
            continue;
        }
        let start = i;
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
        out.push(SqlToken {
            start,
            end: i,
            text: ch.to_string(),
            quoted: false,
        });
    }
    out
}

fn find_unquoted_keyword_pair(tokens: &[SqlToken], first: &str, second: &str) -> Option<usize> {
    tokens.windows(2).position(|w| {
        !w[0].quoted
            && !w[1].quoted
            && w[0].text.eq_ignore_ascii_case(first)
            && w[1].text.eq_ignore_ascii_case(second)
    })
}

fn relax_doris_column_not_null_to_null(sql: &str, action_kw: &str) -> Option<String> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, action_kw, "COLUMN")?;
    for w in tokens[col_idx + 2..].windows(2) {
        if !w[0].quoted
            && !w[1].quoted
            && w[0].text.eq_ignore_ascii_case("NOT")
            && w[1].text.eq_ignore_ascii_case("NULL")
            && sql[w[0].end..w[1].start]
                .bytes()
                .all(|ch| ch.is_ascii_whitespace())
        {
            return Some(format!("{}NULL{}", &sql[..w[0].start], &sql[w[1].end..]));
        }
    }
    None
}

/// Rewrites the column's unquoted `NOT NULL` clause after `MODIFY COLUMN` to `NULL` so Doris
/// can apply type/length/comment updates on existing nullable columns without failing with
/// `Can not change from nullable to non-nullable`.
pub(super) fn relax_doris_modify_not_null_to_null(sql: &str) -> Option<String> {
    relax_doris_column_not_null_to_null(sql, "MODIFY")
}

/// Extracts the target column identifier immediately following `MODIFY COLUMN` (if present).
pub(super) fn extract_modify_column_name(sql: &str) -> Option<String> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, "MODIFY", "COLUMN")?;
    tokens.get(col_idx + 2).map(|t| t.text.clone())
}

/// Extracts the target column identifier immediately following `ADD COLUMN` (if present).
pub(super) fn extract_add_column_name(sql: &str) -> Option<String> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, "ADD", "COLUMN")?;
    tokens.get(col_idx + 2).map(|t| t.text.clone())
}

/// Extracts the target column identifier immediately following `DROP COLUMN` (if present).
pub(super) fn extract_drop_column_name(sql: &str) -> Option<String> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, "DROP", "COLUMN")?;
    tokens.get(col_idx + 2).map(|t| t.text.clone())
}

/// Pure column-level confirmation against an introspected target `TableSchema` for idempotent DDL
/// replay: verifies `AddColumn` exists, `DropColumn` is absent, `ModifyColumn` exists, and
/// `RenameColumn` completed.
pub(super) fn confirm_column_ddl_state_on_schema(
    kind: &DdlEventKind,
    executed_sql: &str,
    target_schema: Option<&TableSchema>,
) -> bool {
    match kind {
        DdlEventKind::DropTable => target_schema.is_none(),
        DdlEventKind::AddColumn => target_schema.is_some_and(|ts| {
            extract_add_column_name(executed_sql).is_none_or(|c| ts.column(&c).is_some())
        }),
        DdlEventKind::DropColumn => target_schema.is_some_and(|ts| {
            extract_drop_column_name(executed_sql).is_none_or(|c| ts.column(&c).is_none())
        }),
        DdlEventKind::ModifyColumn => target_schema.is_some_and(|ts| {
            extract_modify_column_name(executed_sql).is_none_or(|c| ts.column(&c).is_some())
        }),
        DdlEventKind::RenameColumn => {
            match (target_schema, extract_rename_column_pair(executed_sql)) {
                (Some(ts), Some((old_c, new_c))) => {
                    ts.column(&old_c).is_none() && ts.column(&new_c).is_some()
                }
                _ => false,
            }
        }
        _ => target_schema.is_some(),
    }
}

pub(super) async fn introspect_sink_table_schema(
    sink: &RealtimeSinkClient,
    target_db: &str,
    target_table: &str,
) -> Option<TableSchema> {
    match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            dc.introspect_table_schema(target_db, target_table).await.ok()
        }
        RealtimeSinkClient::Mysql(mc) => {
            mc.introspect_table_schema(target_db, target_table).await.ok()
        }
        RealtimeSinkClient::Generic { catalog, .. } => catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(target_db, target_table))
            .await
            .ok(),
    }
}

/// Checks whether a failed DDL during replay matches an idempotent error AND is confirmed on the
/// live target schema (column added/dropped/renamed, or table dropped).
pub(super) async fn confirm_ddl_idempotent_replay_on_sink(
    sink: &RealtimeSinkClient,
    kind: &DdlEventKind,
    target_db: &str,
    target_table: &str,
    executed_sql: &str,
    err_text: &str,
) -> (bool, Option<TableSchema>) {
    let candidate = is_idempotent_ddl_replay_error(kind, err_text)
        || (*kind == DdlEventKind::RenameColumn && is_rename_column_replay_error(err_text));
    if !candidate {
        return (false, None);
    }
    let refreshed = introspect_sink_table_schema(sink, target_db, target_table).await;
    let confirmed = confirm_column_ddl_state_on_schema(kind, executed_sql, refreshed.as_ref());
    (confirmed, refreshed)
}

/// Checks whether a failed DDL during replay on a generic `CatalogClient` matches an idempotent
/// error AND is confirmed on the live target schema (including `RenameTable` old-gone/new-present
/// checks and column-level checks for `AddColumn`/`DropColumn`/`ModifyColumn`/`RenameColumn`).
pub(crate) async fn confirm_ddl_idempotent_replay_on_catalog(
    catalog: &dyn CatalogClient,
    kind: &DdlEventKind,
    target_res: &rustcdc_protocol::ResourceId,
    new_target_res: Option<&rustcdc_protocol::ResourceId>,
    executed_sql: &str,
    err_cause: &str,
) -> (bool, Option<TableSchema>) {
    if *kind == DdlEventKind::RenameTable && is_rename_table_replay_error(err_cause) {
        if let Some(new_res) = new_target_res {
            let old_exists = catalog.introspect_schema(target_res).await.is_ok();
            let new_schema = catalog.introspect_schema(new_res).await.ok();
            if !old_exists && new_schema.is_some() {
                return (true, new_schema);
            }
        }
        return (false, None);
    }
    let candidate = is_idempotent_ddl_replay_error(kind, err_cause)
        || (*kind == DdlEventKind::RenameColumn && is_rename_column_replay_error(err_cause));
    if !candidate {
        return (false, None);
    }
    let refreshed = catalog.introspect_schema(target_res).await.ok();
    let confirmed = confirm_column_ddl_state_on_schema(kind, executed_sql, refreshed.as_ref());
    (confirmed, refreshed)
}

/// Executes a DDL via generic `CatalogClient` with the same Doris compatibility fallbacks used by
/// the MySQL realtime pipeline (`Table is not NORMAL` retry, `nullable -> NOT NULL` relaxation,
/// `MODIFY COLUMN` default preservation, and `ADD COLUMN` incompatible default relaxation).
pub(crate) async fn execute_catalog_ddl_with_doris_fallbacks(
    catalog: &dyn CatalogClient,
    target_engine: EngineType,
    kind: &DdlEventKind,
    target_res: &rustcdc_protocol::ResourceId,
    target_sql: &str,
) -> (Result<bool>, String) {
    execute_catalog_ddl_with_doris_fallbacks_inner(
        catalog,
        target_engine,
        kind,
        target_res,
        target_sql,
        Duration::from_secs(2),
        30,
    )
    .await
}

pub(super) async fn execute_catalog_ddl_with_doris_fallbacks_inner(
    catalog: &dyn CatalogClient,
    target_engine: EngineType,
    kind: &DdlEventKind,
    target_res: &rustcdc_protocol::ResourceId,
    target_sql: &str,
    not_normal_retry_delay: Duration,
    max_not_normal_retries: usize,
) -> (Result<bool>, String) {
    let mut current_sql = target_sql.to_string();
    let mut tried_nullable = false;
    let mut tried_modify_default = false;
    let mut tried_add_default = false;
    let mut not_normal_retries = 0usize;

    loop {
        let res = catalog.execute_ddl(&current_sql).await;
        let Err(ref e) = res else {
            return (res, current_sql);
        };
        if target_engine != EngineType::Doris {
            return (res, current_sql);
        }
        let err_cause = format_ddl_error_cause(e);

        if is_doris_table_not_normal_error(&err_cause)
            && not_normal_retries < max_not_normal_retries
        {
            not_normal_retries += 1;
            warn!(
                "Doris table {}.{} is not NORMAL during generic DDL ({}); waiting {:?} before retry {}/{}",
                target_res.namespace,
                target_res.name,
                err_cause,
                not_normal_retry_delay,
                not_normal_retries,
                max_not_normal_retries
            );
            if !not_normal_retry_delay.is_zero() {
                tokio::time::sleep(not_normal_retry_delay).await;
            }
            continue;
        }

        if *kind == DdlEventKind::ModifyColumn
            && !tried_nullable
            && is_doris_nullable_to_not_null_error(&err_cause)
        {
            tried_nullable = true;
            if let Some(relaxed) = relax_doris_modify_not_null_to_null(&current_sql) {
                warn!(
                    "Doris rejected nullable->NOT NULL on {}.{}; retrying MODIFY COLUMN preserving NULL: {}",
                    target_res.namespace, target_res.name, relaxed
                );
                current_sql = relaxed;
                continue;
            }
        }

        if *kind == DdlEventKind::ModifyColumn
            && !tried_modify_default
            && is_doris_cannot_change_default_error(&err_cause)
        {
            tried_modify_default = true;
            let live_default = match extract_modify_column_name(&current_sql) {
                Some(col_name) => catalog
                    .introspect_schema(target_res)
                    .await
                    .ok()
                    .and_then(|ts| {
                        ts.column(&col_name).and_then(|c| {
                            let raw = c.default_value.as_deref()?;
                            if raw.trim().eq_ignore_ascii_case("NULL") {
                                return None;
                            }
                            let clause = rustcdc_schema::format_doris_default_clause(
                                c,
                                &c.raw_column_type,
                                c.nullable,
                            );
                            (!clause.is_empty()).then_some(clause)
                        })
                    }),
                None => None,
            };
            if let Some(rewritten) =
                strip_or_replace_doris_default_clause(&current_sql, live_default.as_deref())
            {
                warn!(
                    "Doris rejected MODIFY COLUMN default change on {}.{}; retrying with Doris existing default: {}",
                    target_res.namespace, target_res.name, rewritten
                );
                current_sql = rewritten;
                continue;
            }
        }

        if *kind == DdlEventKind::AddColumn
            && !tried_add_default
            && is_doris_add_column_default_error(&err_cause)
        {
            tried_add_default = true;
            if let Some(relaxed) = relax_doris_add_column_default_to_null(&current_sql) {
                warn!(
                    "Doris rejected ADD COLUMN default on {}.{}; retrying as NULL without DEFAULT: {}",
                    target_res.namespace, target_res.name, relaxed
                );
                current_sql = relaxed;
                continue;
            }
        }

        return (res, current_sql);
    }
}

/// Extracts `(old_col, new_col)` from `ALTER TABLE ... RENAME COLUMN old [TO] new`.
pub(super) fn extract_rename_column_pair(sql: &str) -> Option<(String, String)> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, "RENAME", "COLUMN")?;
    let old_tok = tokens.get(col_idx + 2)?;
    let next_tok = tokens.get(col_idx + 3)?;
    let new_tok = if !next_tok.quoted && next_tok.text.eq_ignore_ascii_case("TO") {
        tokens.get(col_idx + 4)?
    } else {
        next_tok
    };
    Some((old_tok.text.clone(), new_tok.text.clone()))
}

/// Strips or replaces the unquoted `DEFAULT <expr>` clause in a Doris `ADD`/`MODIFY COLUMN`
/// statement without touching quoted `COMMENT` or identifier text.
pub(super) fn strip_or_replace_doris_default_clause(
    sql: &str,
    new_default: Option<&str>,
) -> Option<String> {
    let tokens = scan_sql_tokens(sql);
    let col_idx = find_unquoted_keyword_pair(&tokens, "MODIFY", "COLUMN")
        .or_else(|| find_unquoted_keyword_pair(&tokens, "ADD", "COLUMN"))?;
    let tail = &tokens[col_idx + 2..];

    if let Some(rel_idx) = tail
        .iter()
        .position(|t| !t.quoted && t.text.eq_ignore_ascii_case("DEFAULT"))
    {
        let def_tok = &tail[rel_idx];
        let val_tok = tail.get(rel_idx + 1)?;
        let mut val_end = val_tok.end;
        if !val_tok.quoted {
            if val_tok.text.eq_ignore_ascii_case("CURRENT_TIMESTAMP") {
                if tail.get(rel_idx + 2).is_some_and(|t| !t.quoted && t.text == "(") {
                    if let Some(close_rel) = tail[rel_idx + 2..]
                        .iter()
                        .position(|t| !t.quoted && t.text == ")")
                    {
                        val_end = tail[rel_idx + 2 + close_rel].end;
                    }
                }
            } else if matches!(val_tok.text.as_str(), "-" | "+") {
                if let Some(num_tok) = tail.get(rel_idx + 2) {
                    val_end = num_tok.end;
                    if tail.get(rel_idx + 3).is_some_and(|t| !t.quoted && t.text == ".") {
                        if let Some(frac) = tail.get(rel_idx + 4) {
                            val_end = frac.end;
                        }
                    }
                }
            } else if tail.get(rel_idx + 2).is_some_and(|t| !t.quoted && t.text == ".") {
                if let Some(frac) = tail.get(rel_idx + 3) {
                    val_end = frac.end;
                }
            }
        }
        let mut clause_start = def_tok.start;
        while clause_start > 0 && sql.as_bytes()[clause_start - 1].is_ascii_whitespace() {
            clause_start -= 1;
        }
        let rep = new_default.unwrap_or("");
        let rewritten = format!("{}{}{}", &sql[..clause_start], rep, &sql[val_end..]);
        return (rewritten != sql).then_some(rewritten);
    }

    let rep = new_default.filter(|s| !s.trim().is_empty())?;
    if let Some(cmt_tok) = tail
        .iter()
        .find(|t| !t.quoted && t.text.eq_ignore_ascii_case("COMMENT"))
    {
        let mut insert_at = cmt_tok.start;
        while insert_at > 0 && sql.as_bytes()[insert_at - 1].is_ascii_whitespace() {
            insert_at -= 1;
        }
        return Some(format!("{}{}{}", &sql[..insert_at], rep, &sql[insert_at..]));
    }
    let trimmed_end = sql.trim_end();
    if let Some(without_semi) = trimmed_end.strip_suffix(';') {
        Some(format!("{}{};", without_semi.trim_end(), rep))
    } else {
        Some(format!("{}{}", trimmed_end, rep))
    }
}

/// Drops an incompatible `DEFAULT` clause from a Doris `ADD COLUMN` statement and relaxes
/// `NOT NULL` to `NULL` so the column can still be added cleanly while preserving `COMMENT`.
pub(super) fn relax_doris_add_column_default_to_null(sql: &str) -> Option<String> {
    let stripped = strip_or_replace_doris_default_clause(sql, None);
    let base = stripped.as_deref().unwrap_or(sql);
    let relaxed = relax_doris_column_not_null_to_null(base, "ADD");
    match (stripped, relaxed) {
        (_, Some(r)) => Some(r),
        (Some(s), None) => Some(s),
        (None, None) => None,
    }
}


pub(super) fn escape_sql_ident_for_engine(name: &str, engine: EngineType) -> String {
    if matches!(
        engine,
        EngineType::Postgres | EngineType::Kingbase | EngineType::Rustsql
    ) {
        format!("\"{}\"", name.replace('"', "\"\""))
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MissingTargetColumn {
    pub(super) target_column: String,
    pub(super) sql_type: String,
    pub(super) comment: Option<String>,
}

/// Validates explicit field mappings against `source_schema` and computes every expected target
/// column (mapped business columns + enabled system metadata columns) missing from `target_schema`.
/// Validates whether a field mapping's `source_column` (plain column, JSONPath `$.a.b` / `$`,
/// or legacy dotted/indexed path `a.b` / `a[0]`) references an existing column in `source_schema`.
fn mapping_source_column_exists(source_schema: &TableSchema, raw_sc: &str) -> bool {
    let sc = raw_sc.trim();
    if sc.is_empty() {
        return true;
    }
    if source_schema.column(sc).is_some() {
        return true;
    }
    if rustcdc_protocol::JsonPath::is_json_path(sc) {
        let Ok(jp) = rustcdc_protocol::JsonPath::parse(sc) else {
            return false;
        };
        if jp.is_root() {
            return true;
        }
        return jp
            .root_column()
            .is_some_and(|root| source_schema.column(root).is_some());
    }
    if sc.contains('.') || sc.contains('[') {
        let root = rustcdc_protocol::extract_root_column_name(sc);
        return !root.is_empty() && source_schema.column(root).is_some();
    }
    false
}

#[allow(clippy::too_many_arguments)]
pub(super) fn compute_missing_target_columns(
    source_engine: EngineType,
    target_engine: EngineType,
    source_schema: &TableSchema,
    ddl_schema: &TableSchema,
    target_schema: &TableSchema,
    effective_mappings: &[FieldMappingItem],
    override_cfg: Option<&TableMappingOverride>,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
) -> Result<Vec<MissingTargetColumn>> {
    // 1. Fail fast if an explicit field mapping references a source column that does not exist.
    if !effective_mappings.is_empty() {
        let missing_src: Vec<&str> = effective_mappings
            .iter()
            .filter(|m| m.constant_expr.as_deref().map(str::trim).unwrap_or("").is_empty())
            .filter_map(|m| m.source_column.as_deref().map(str::trim))
            .filter(|sc| !sc.is_empty() && !mapping_source_column_exists(source_schema, sc))
            .collect();
        if !missing_src.is_empty() {
            return Err(anyhow!(
                "{} 字段映射校验失败：源表 {}.{} 不存在映射引用的源字段 {:?}（请在「字段映射」中修正或移除）",
                FATAL_POLICY_PREFIX,
                source_schema.database,
                source_schema.table,
                missing_src
            ));
        }
    }

    let excluded: &[String] = override_cfg
        .map(|o| o.excluded_columns.as_slice())
        .unwrap_or(&[]);
    let type_overrides = override_cfg.map(|o| &o.column_type_overrides);

    let mut expected: Vec<MissingTargetColumn> = Vec::new();
    let mut seen_lower: HashSet<String> = HashSet::new();

    for col in &ddl_schema.columns {
        if excluded.iter().any(|ex| ex.eq_ignore_ascii_case(&col.name)) {
            continue;
        }
        let target_col = apply_case(&col.name, config.target.case_strategy);
        let low = target_col.to_ascii_lowercase();
        if !seen_lower.insert(low) {
            continue;
        }
        let mapping_ty = effective_mappings
            .iter()
            .find(|m| {
                m.target_column.eq_ignore_ascii_case(&col.name)
                    || m.target_column.eq_ignore_ascii_case(&target_col)
            })
            .and_then(|m| m.target_type.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
        let override_ty = mapping_ty.or_else(|| {
            type_overrides.and_then(|ov| {
                ov.iter()
                    .find(|(k, _)| {
                        k.eq_ignore_ascii_case(&col.name) || k.eq_ignore_ascii_case(&target_col)
                    })
                    .map(|(_, v)| v.trim().to_string())
                    .filter(|v| !v.is_empty())
            })
        });
        let override_ty = match override_ty {
            Some(raw_ty) => Some(rustcdc_schema::validate_sql_type_override(&raw_ty).map_err(
                |e| {
                    anyhow!(
                        "{} 表 {}.{} 列 '{}' 的目标类型覆写非法: {}",
                        FATAL_POLICY_PREFIX,
                        source_schema.database,
                        source_schema.table,
                        target_col,
                        e
                    )
                },
            )?),
            None => None,
        };
        let sql_type = override_ty.unwrap_or_else(|| {
            map_column_type(
                source_engine,
                target_engine,
                col,
                false,
                adv.timestamp_precision,
            )
            .sql_type
        });
        expected.push(MissingTargetColumn {
            target_column: target_col,
            sql_type,
            comment: col.comment.clone(),
        });
    }

    let sys = &config.target.system_metadata;
    if sys.enabled {
        let ts_ty = match target_engine {
            EngineType::Postgres | EngineType::Kingbase => "TIMESTAMP(3)",
            EngineType::Rustsql => "DATETIME",
            _ => "DATETIME(3)",
        };
        let mut push_sys = |raw_name: &str, sql_type: &str, cmt: &str| {
            let tcol = apply_case(raw_name, config.target.case_strategy);
            if seen_lower.insert(tcol.to_ascii_lowercase()) {
                expected.push(MissingTargetColumn {
                    target_column: tcol,
                    sql_type: sql_type.to_string(),
                    comment: Some(cmt.to_string()),
                });
            }
        };
        if sys.include_processing_time {
            let pcol = if sys.processing_time_column.trim().is_empty() {
                "processing_time_wedata_di"
            } else {
                sys.processing_time_column.trim()
            };
            push_sys(pcol, ts_ty, "RustCDC processing time");
        }
        if sys.include_op_type {
            push_sys("__op_type__", "VARCHAR(16)", "RustCDC DML operation type");
        }
        if sys.include_event_time {
            push_sys("__event_time__", ts_ty, "RustCDC source event time");
        }
        if sys.include_source_db {
            push_sys("__src_db__", "VARCHAR(128)", "RustCDC source database");
        }
        if sys.include_source_table {
            push_sys("__src_table__", "VARCHAR(128)", "RustCDC source table");
        }
        if sys.include_source_ds_id {
            push_sys("__src_ds_id__", "BIGINT", "RustCDC source data source id");
        }
    }

    Ok(expected
        .into_iter()
        .filter(|col| target_schema.column(&col.target_column).is_none())
        .collect())
}

pub(super) fn build_add_missing_column_sql(
    target_engine: EngineType,
    target_db: &str,
    target_table: &str,
    col: &MissingTargetColumn,
) -> String {
    let target_fq = format!(
        "{}.{}",
        escape_sql_ident_for_engine(target_db, target_engine),
        escape_sql_ident_for_engine(target_table, target_engine)
    );
    let col_ident = escape_sql_ident_for_engine(&col.target_column, target_engine);
    if matches!(
        target_engine,
        EngineType::Postgres | EngineType::Kingbase | EngineType::Rustsql
    ) {
        format!(
            "ALTER TABLE {} ADD COLUMN {} {}",
            target_fq, col_ident, col.sql_type
        )
    } else {
        let cmt = col
            .comment
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| format!(" COMMENT '{}'", s.replace('\\', "\\\\").replace('\'', "''")))
            .unwrap_or_default();
        format!(
            "ALTER TABLE {} ADD COLUMN {} {} NULL{}",
            target_fq, col_ident, col.sql_type, cmt
        )
    }
}

/// Reconciles an already-existing relational/columnar target table against expected mapped columns
/// at task startup:
/// - When `ddl_policy.add_column == AutoApply`, automatically executes `ALTER TABLE ADD COLUMN`
///   for every missing column and returns the refreshed `TableSchema`.
/// - Otherwise fails fast with `FATAL_POLICY_ERROR` listing the exact unmapped/missing columns.
#[allow(clippy::too_many_arguments)]
pub(super) async fn reconcile_existing_target_columns(
    source_engine: EngineType,
    target_engine: EngineType,
    sink: &RealtimeSinkClient,
    source_schema: &TableSchema,
    ddl_schema: &TableSchema,
    target_schema: TableSchema,
    effective_mappings: &[FieldMappingItem],
    override_cfg: Option<&TableMappingOverride>,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
) -> Result<TableSchema> {
    if !matches!(
        target_engine,
        EngineType::Doris
            | EngineType::Mysql
            | EngineType::Oceanbase
            | EngineType::Postgres
            | EngineType::Kingbase
            | EngineType::Rustsql
    ) || target_schema.columns.is_empty()
    {
        return Ok(target_schema);
    }

    let missing = compute_missing_target_columns(
        source_engine,
        target_engine,
        source_schema,
        ddl_schema,
        &target_schema,
        effective_mappings,
        override_cfg,
        config,
        adv,
    )?;
    if missing.is_empty() {
        return Ok(target_schema);
    }

    let missing_names: Vec<&str> = missing.iter().map(|c| c.target_column.as_str()).collect();
    if config.runtime.ddl_policy.add_column != DdlAction::AutoApply {
        if config.runtime.column_not_match_policy == ColumnNotMatchPolicy::Ignore {
            warn!(
                "Startup schema alignment (column_not_match_policy=ignore): target {}.{} is missing {} mapped column(s) {:?}; will drop those columns on write without failing",
                target_schema.database,
                target_schema.table,
                missing_names.len(),
                missing_names
            );
            return Ok(target_schema);
        }
        return Err(anyhow!(
            "{} 字段映射校验失败：目标表 {}.{} 缺少 {} 个映射字段 {:?}（请在「字段映射」中移除/修改映射、开启 DDL「新增列 → 自动同步」自动补齐，或在运行设置中将「列不匹配策略」改为忽略多余源列）",
            FATAL_POLICY_PREFIX,
            target_schema.database,
            target_schema.table,
            missing_names.len(),
            missing_names
        ));
    }

    info!(
        "Startup schema alignment: target {}.{} is missing {} mapped column(s) {:?}; auto-adding via add_column=auto_apply",
        target_schema.database,
        target_schema.table,
        missing_names.len(),
        missing_names
    );
    for col in &missing {
        let add_sql = build_add_missing_column_sql(
            target_engine,
            &target_schema.database,
            &target_schema.table,
            col,
        );
        if let Err(e) =
            execute_ddl_on_sink(sink, &target_schema.database, &target_schema.table, &add_sql).await
        {
            let err_s = format_ddl_error_chain(&e);
            let err_cause = format_ddl_error_cause(&e);
            if !is_idempotent_ddl_replay_error(&DdlEventKind::AddColumn, &err_cause) {
                return Err(anyhow!(
                    "{} 自动补齐目标表 {}.{} 缺失列 `{}` 失败: {} | SQL: {}",
                    FATAL_POLICY_PREFIX,
                    target_schema.database,
                    target_schema.table,
                    col.target_column,
                    err_s,
                    add_sql
                ));
            }
        }
    }

    // Re-introspect target schema once so downstream writers see all newly added columns.
    let refreshed = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            let mut s = dc
                .introspect_table_schema(&target_schema.database, &target_schema.table)
                .await?;
            if s.table_model.as_deref() == Some("UNIQUE_MOR")
                && target_schema.table_model.as_deref() == Some("UNIQUE")
            {
                s.table_model = Some("UNIQUE".to_string());
            } else if s.table_model.as_deref() == Some("UNIQUE_MOR") {
                s.table_model = dc
                    .confirm_table_model(
                        &target_schema.database,
                        &target_schema.table,
                        s.table_model.clone(),
                    )
                    .await;
            }
            s
        }
        RealtimeSinkClient::Mysql(mc) => {
            mc.introspect_table_schema(&target_schema.database, &target_schema.table)
                .await?
        }
        RealtimeSinkClient::Generic { catalog, .. } => catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(
                &target_schema.database,
                &target_schema.table,
            ))
            .await
            .unwrap_or(target_schema),
    };
    Ok(refreshed)
}

pub(super) async fn execute_ddl_on_sink(
    sink: &RealtimeSinkClient,
    target_db: &str,
    target_table: &str,
    target_sql: &str,
) -> Result<bool> {
    match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            let mut baseline_job_id = dc
                .latest_schema_change_job_id(target_db, target_table)
                .await;
            if let Err(first_err) = dc.execute_sql(target_sql).await {
                let err_s = format_ddl_error_chain(&first_err);
                let err_cause = format_ddl_error_cause(&first_err);
                if is_doris_table_not_normal_error(&err_cause) {
                    warn!(
                        "Doris table {}.{} is not NORMAL before DDL ({}); waiting for in-flight schema change then retrying once",
                        target_db, target_table, err_s
                    );
                    dc.wait_schema_change_ready(target_db, target_table, 120).await?;
                    baseline_job_id = dc
                        .latest_schema_change_job_id(target_db, target_table)
                        .await;
                    dc.execute_sql(target_sql).await?;
                } else {
                    return Err(first_err);
                }
            }
            dc.wait_schema_change_ready_since(
                target_db,
                target_table,
                120,
                baseline_job_id.as_deref(),
            )
            .await?;
            Ok(true)
        }
        RealtimeSinkClient::Mysql(mc) => {
            mc.execute_sql(target_sql).await?;
            Ok(true)
        }
        RealtimeSinkClient::Generic { catalog, .. } => catalog.execute_ddl(target_sql).await,
    }
}

pub(super) async fn execute_ddl_with_doris_fallbacks(
    sink: &RealtimeSinkClient,
    target_engine: EngineType,
    kind: &DdlEventKind,
    target_db: &str,
    target_table: &str,
    target_sql: &str,
) -> (Result<bool>, String) {
    let mut current_sql = target_sql.to_string();
    let mut tried_nullable = false;
    let mut tried_modify_default = false;
    let mut tried_add_default = false;

    for _attempt in 0..4 {
        let res = execute_ddl_on_sink(sink, target_db, target_table, &current_sql).await;
        let Err(ref e) = res else {
            return (res, current_sql);
        };
        if target_engine != EngineType::Doris {
            return (res, current_sql);
        }
        let err_s = format_ddl_error_cause(e);

        if *kind == DdlEventKind::ModifyColumn
            && !tried_nullable
            && is_doris_nullable_to_not_null_error(&err_s)
        {
            tried_nullable = true;
            if let Some(relaxed) = relax_doris_modify_not_null_to_null(&current_sql) {
                warn!(
                    "Doris rejected nullable->NOT NULL on {}.{}; retrying MODIFY COLUMN preserving NULL: {}",
                    target_db, target_table, relaxed
                );
                current_sql = relaxed;
                continue;
            }
        }

        if *kind == DdlEventKind::ModifyColumn
            && !tried_modify_default
            && is_doris_cannot_change_default_error(&err_s)
        {
            tried_modify_default = true;
            let live_default = match (sink, extract_modify_column_name(&current_sql)) {
                (RealtimeSinkClient::Doris { sql: dc, .. }, Some(col_name)) => dc
                    .introspect_table_schema(target_db, target_table)
                    .await
                    .ok()
                    .and_then(|ts| {
                        ts.column(&col_name).and_then(|c| {
                            let raw = c.default_value.as_deref()?;
                            if raw.trim().eq_ignore_ascii_case("NULL") {
                                return None;
                            }
                            let clause = rustcdc_schema::format_doris_default_clause(
                                c,
                                &c.raw_column_type,
                                c.nullable,
                            );
                            (!clause.is_empty()).then_some(clause)
                        })
                    }),
                _ => None,
            };
            if let Some(rewritten) =
                strip_or_replace_doris_default_clause(&current_sql, live_default.as_deref())
            {
                warn!(
                    "Doris rejected MODIFY COLUMN default change on {}.{}; retrying with Doris existing default: {}",
                    target_db, target_table, rewritten
                );
                current_sql = rewritten;
                continue;
            }
        }

        if *kind == DdlEventKind::AddColumn
            && !tried_add_default
            && is_doris_add_column_default_error(&err_s)
        {
            tried_add_default = true;
            if let Some(relaxed) = relax_doris_add_column_default_to_null(&current_sql) {
                warn!(
                    "Doris rejected ADD COLUMN default on {}.{}; retrying as NULL without DEFAULT: {}",
                    target_db, target_table, relaxed
                );
                current_sql = relaxed;
                continue;
            }
        }

        return (res, current_sql);
    }

    let final_res = execute_ddl_on_sink(sink, target_db, target_table, &current_sql).await;
    (final_res, current_sql)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_ghost_cutover_diff(
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    source_db: &str,
    source_table: &str,
    target_db: &str,
    target_table: &str,
    prev_source_schema: Option<&TableSchema>,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
) -> Result<TableRuntimeMeta> {
    let target_exists = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => dc.table_exists(target_db, target_table).await?,
        RealtimeSinkClient::Mysql(mc) => mc
            .introspect_table_schema(target_db, target_table)
            .await
            .is_ok(),
        RealtimeSinkClient::Generic { catalog, .. } => catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(target_db, target_table))
            .await
            .is_ok(),
    };
    if !target_exists {
        return prepare_table_meta(
            src_mysql,
            target_ds,
            sink,
            source_db,
            source_table,
            config,
            adv,
            None,
            source_row_image,
        )
        .await;
    }

    let new_src = src_mysql
        .introspect_table_schema(source_db, source_table)
        .await?;
    let cur_tgt = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            dc.introspect_table_schema(target_db, target_table).await?
        }
        RealtimeSinkClient::Mysql(mc) => mc.introspect_table_schema(target_db, target_table).await?,
        RealtimeSinkClient::Generic { catalog, .. } => catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(target_db, target_table))
            .await
            .unwrap_or_else(|_| new_src.clone()),
    };
    let override_cfg = config
        .target
        .table_overrides
        .iter()
        .find(|o| {
            o.source_db.eq_ignore_ascii_case(source_db)
                && o.source_table.eq_ignore_ascii_case(source_table)
        })
        .cloned();
    let excl: &[String] = override_cfg
        .as_ref()
        .map(|o| o.excluded_columns.as_slice())
        .unwrap_or(&[]);
    let target_fq = format!(
        "{}.{}",
        escape_sql_ident_for_engine(target_db, target_ds.engine_type),
        escape_sql_ident_for_engine(target_table, target_ds.engine_type)
    );

    // Collect schema diffs upfront so ErrorStop policies and suspected column renames
    // are enforced strictly BEFORE mutating the target table (CORE-P0-11).
    let added_cols: Vec<&ColumnSchema> = new_src
        .columns
        .iter()
        .filter(|sc| !excl.iter().any(|e| e.eq_ignore_ascii_case(&sc.name)))
        .filter(|sc| {
            let tcol = apply_case(&sc.name, config.target.case_strategy);
            !cur_tgt
                .columns
                .iter()
                .any(|tc| tc.name.eq_ignore_ascii_case(&tcol))
        })
        .collect();

    let dropped_cols: Vec<&ColumnSchema> = prev_source_schema
        .map(|prev_src| {
            prev_src
                .columns
                .iter()
                .filter(|old_sc| !excl.iter().any(|e| e.eq_ignore_ascii_case(&old_sc.name)))
                .filter(|old_sc| {
                    !new_src
                        .columns
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(&old_sc.name))
                })
                .filter(|old_sc| {
                    let tcol = apply_case(&old_sc.name, config.target.case_strategy);
                    cur_tgt
                        .columns
                        .iter()
                        .any(|tc| tc.name.eq_ignore_ascii_case(&tcol))
                })
                .collect()
        })
        .unwrap_or_default();

    // Refuse suspected column rename (simultaneous drop + add during gh-ost/pt-osc cutover)
    // instead of silently destroying historical column data via DROP + ADD.
    if !added_cols.is_empty() && !dropped_cols.is_empty() {
        let added_names: Vec<&str> = added_cols.iter().map(|c| c.name.as_str()).collect();
        let dropped_names: Vec<&str> = dropped_cols.iter().map(|c| c.name.as_str()).collect();
        return Err(anyhow!(
            "{} gh-ost/pt-osc 切表 {}.{} 同时出现删列 ({:?}) 与增列 ({:?})，疑似列改名；为防静默销毁历史列数据已阻断，请手工核对目标表结构后再恢复",
            FATAL_POLICY_PREFIX,
            source_db,
            source_table,
            dropped_names,
            added_names
        ));
    }

    // 1. Add columns that appeared in the cutover source table
    if !added_cols.is_empty() {
        match config.runtime.ddl_policy.add_column {
            DdlAction::ErrorStop => {
                let names: Vec<&str> = added_cols.iter().map(|c| c.name.as_str()).collect();
                return Err(anyhow!(
                    "{} DDL blocked by ErrorStop policy during gh-ost/pt-osc cutover on {}.{}: ADD COLUMN {:?}",
                    FATAL_POLICY_PREFIX,
                    source_db,
                    source_table,
                    names
                ));
            }
            DdlAction::Ignore => {}
            DdlAction::AutoApply => {
                for sc in &added_cols {
                    let tcol = apply_case(&sc.name, config.target.case_strategy);
                    let mapped = map_column_type(
                        EngineType::Mysql,
                        target_ds.engine_type,
                        sc,
                        false,
                        adv.timestamp_precision,
                    );
                    let add_sql = format!(
                        "ALTER TABLE {} ADD COLUMN {} {} NULL",
                        target_fq,
                        escape_sql_ident_for_engine(&tcol, target_ds.engine_type),
                        mapped.sql_type
                    );
                    info!(
                        "Applying gh-ost/pt-osc cutover ADD COLUMN on {}.{}: {}",
                        target_db, target_table, add_sql
                    );
                    let _ = execute_ddl_on_sink(sink, target_db, target_table, &add_sql).await?;
                }
            }
        }
    }

    // 2. Drop columns that disappeared compared to previous source schema
    if !dropped_cols.is_empty() {
        match config.runtime.ddl_policy.drop_column {
            DdlAction::ErrorStop => {
                let names: Vec<&str> = dropped_cols.iter().map(|c| c.name.as_str()).collect();
                return Err(anyhow!(
                    "{} DDL blocked by ErrorStop policy during gh-ost/pt-osc cutover on {}.{}: DROP COLUMN {:?}",
                    FATAL_POLICY_PREFIX,
                    source_db,
                    source_table,
                    names
                ));
            }
            DdlAction::Ignore => {}
            DdlAction::AutoApply => {
                for old_sc in &dropped_cols {
                    let tcol = apply_case(&old_sc.name, config.target.case_strategy);
                    let drop_sql = format!(
                        "ALTER TABLE {} DROP COLUMN {}",
                        target_fq,
                        escape_sql_ident_for_engine(&tcol, target_ds.engine_type)
                    );
                    info!(
                        "Applying gh-ost/pt-osc cutover DROP COLUMN on {}.{}: {}",
                        target_db, target_table, drop_sql
                    );
                    let _ = execute_ddl_on_sink(sink, target_db, target_table, &drop_sql).await?;
                }
            }
        }
    }

    // 3. Modify columns whose mapped type changed during gh-ost/pt-osc online cutover
    if let Some(prev_src) = prev_source_schema {
        for new_sc in &new_src.columns {
            if excl.iter().any(|e| e.eq_ignore_ascii_case(&new_sc.name)) {
                continue;
            }
            let Some(old_sc) = prev_src
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&new_sc.name))
            else {
                continue;
            };
            if old_sc.raw_column_type.eq_ignore_ascii_case(&new_sc.raw_column_type)
                && old_sc.nullable == new_sc.nullable
            {
                continue;
            }
            let tcol = apply_case(&new_sc.name, config.target.case_strategy);
            if new_sc.is_virtual_generated && cur_tgt.column(&tcol).is_none() {
                continue;
            }
            let is_key_col = cur_tgt
                .primary_keys
                .iter()
                .any(|pk| pk.eq_ignore_ascii_case(&tcol));
            let old_mapped = map_column_type(
                EngineType::Mysql,
                target_ds.engine_type,
                old_sc,
                is_key_col,
                adv.timestamp_precision,
            );
            let new_mapped = map_column_type(
                EngineType::Mysql,
                target_ds.engine_type,
                new_sc,
                is_key_col,
                adv.timestamp_precision,
            );
            let cur_tgt_col = cur_tgt.column(&tcol);
            let target_already_nullable = target_ds.engine_type == EngineType::Doris
                && cur_tgt_col.is_some_and(|c| c.nullable);
            let is_doris_key_col = is_key_col || cur_tgt_col.is_some_and(|c| c.is_doris_key);
            if old_mapped.sql_type.eq_ignore_ascii_case(&new_mapped.sql_type)
                && (old_sc.nullable == new_sc.nullable
                    || (target_already_nullable && !new_sc.nullable && !is_key_col))
            {
                continue;
            }
            match config.runtime.ddl_policy.modify_column_type {
                DdlAction::ErrorStop => {
                    return Err(anyhow!(
                        "{} DDL blocked by ErrorStop policy during gh-ost/pt-osc cutover on {}.{}: MODIFY COLUMN {} ({} -> {})",
                        FATAL_POLICY_PREFIX,
                        source_db,
                        source_table,
                        new_sc.name,
                        old_mapped.sql_type,
                        new_mapped.sql_type
                    ));
                }
                DdlAction::Ignore => continue,
                DdlAction::AutoApply => {}
            }
            if target_ds.engine_type == EngineType::Rustsql {
                return Err(anyhow!(
                    "{} RustSQL (SQLite) 不支持原地修改列类型 ({}.{}.{} {} -> {})，请配置 modify_column_type=ignore 或手工重建表",
                    FATAL_POLICY_PREFIX,
                    source_db,
                    source_table,
                    new_sc.name,
                    old_mapped.sql_type,
                    new_mapped.sql_type
                ));
            }
            let qcol = escape_sql_ident_for_engine(&tcol, target_ds.engine_type);
            let mod_sql = if matches!(target_ds.engine_type, EngineType::Postgres | EngineType::Kingbase) {
                let null_clause = if is_key_col || !new_sc.nullable {
                    format!(", ALTER COLUMN {} SET NOT NULL", qcol)
                } else {
                    format!(", ALTER COLUMN {} DROP NOT NULL", qcol)
                };
                format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {}{}",
                    target_fq, qcol, new_mapped.sql_type, null_clause
                )
            } else {
                let effective_nullable =
                    !(is_key_col || (!new_sc.nullable && !target_already_nullable));
                let null_str = if effective_nullable { "NULL" } else { "NOT NULL" };
                let key_kw = if target_ds.engine_type == EngineType::Doris && is_doris_key_col {
                    "KEY "
                } else {
                    ""
                };
                let def_clause = if target_ds.engine_type == EngineType::Doris {
                    cur_tgt_col
                        .filter(|c| {
                            c.default_value
                                .as_deref()
                                .is_some_and(|v| !v.trim().eq_ignore_ascii_case("NULL"))
                        })
                        .map(|c| {
                            rustcdc_schema::format_doris_default_clause(
                                c,
                                &new_mapped.sql_type,
                                effective_nullable,
                            )
                        })
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                format!(
                    "ALTER TABLE {} MODIFY COLUMN {} {} {}{}{}",
                    target_fq, qcol, new_mapped.sql_type, key_kw, null_str, def_clause
                )
            };
            info!(
                "Applying gh-ost/pt-osc cutover MODIFY COLUMN on {}.{}: {}",
                target_db, target_table, mod_sql
            );
            let (mod_res, _) = execute_ddl_with_doris_fallbacks(
                sink,
                target_ds.engine_type,
                &DdlEventKind::ModifyColumn,
                target_db,
                target_table,
                &mod_sql,
            )
            .await;
            let _ = mod_res?;
        }
    }

    let refreshed_tgt = match sink {
        RealtimeSinkClient::Doris { sql: dc, .. } => {
            dc.introspect_table_schema(target_db, target_table).await?
        }
        RealtimeSinkClient::Mysql(mc) => mc.introspect_table_schema(target_db, target_table).await?,
        RealtimeSinkClient::Generic { catalog, .. } => catalog
            .introspect_schema(&rustcdc_protocol::ResourceId::new(target_db, target_table))
            .await
            .unwrap_or_else(|_| new_src.clone()),
    };
    let target_is_unique = refreshed_tgt.is_doris_unique();
    let row_filter = override_cfg
        .as_ref()
        .and_then(|o| o.where_filter.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(RowFilterExpr::parse)
        .transpose()?;
    let effective_field_mappings =
        effective_realtime_table_mappings(config, override_cfg.as_ref()).to_vec();
    Ok(TableRuntimeMeta {
        source_db: source_db.to_string(),
        source_table: source_table.to_string(),
        target_db: target_db.to_string(),
        target_table: target_table.to_string(),
        source_schema: new_src,
        target_schema: refreshed_tgt,
        target_is_unique,
        override_cfg,
        effective_field_mappings,
        row_filter,
        last_ddl_pos: None,
    })
}

/// Synchronizes `meta.effective_field_mappings` after `evolve_source_schema_from_mysql_ddl`:
/// - `RENAME COLUMN` / `CHANGE COLUMN` (when `rename_column == AutoApply`): updates renamed
///   `source_column` (and `target_column` if it previously tracked `apply_case(old)`).
/// - `DROP COLUMN` (when `drop_column == AutoApply`): prunes mappings referencing dropped columns.
/// - `ADD COLUMN` (when `add_column == AutoApply`): appends newly added non-excluded columns.
pub(super) fn sync_effective_field_mappings_after_ddl(
    meta: &mut TableRuntimeMeta,
    prev_columns: &[rustcdc_schema::ColumnSchema],
    sql: &str,
    default_db: &str,
    config: &RealtimeTaskConfig,
) {
    if meta.effective_field_mappings.is_empty() {
        return;
    }
    let mut renamed_pairs: Vec<(String, String)> = Vec::new();
    let mut dropped_cols: Vec<String> = Vec::new();
    if let Ok(stmts) =
        sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, sql)
    {
        for stmt in stmts {
            let sqlparser::ast::Statement::AlterTable {
                name, operations, ..
            } = stmt
            else {
                continue;
            };
            let parts: Vec<&str> = name.0.iter().map(|i| i.value.as_str()).collect();
            let (sdb, stbl) = match parts.as_slice() {
                [tbl] => (default_db, *tbl),
                [.., db, tbl] => (*db, *tbl),
                _ => continue,
            };
            if !sdb.eq_ignore_ascii_case(&meta.source_db)
                || !stbl.eq_ignore_ascii_case(&meta.source_table)
            {
                continue;
            }
            for op in operations {
                match op {
                    sqlparser::ast::AlterTableOperation::RenameColumn {
                        old_column_name,
                        new_column_name,
                    } => {
                        if !old_column_name
                            .value
                            .eq_ignore_ascii_case(&new_column_name.value)
                        {
                            renamed_pairs.push((old_column_name.value, new_column_name.value));
                        }
                    }
                    sqlparser::ast::AlterTableOperation::ChangeColumn {
                        old_name, new_name, ..
                    } => {
                        if !old_name.value.eq_ignore_ascii_case(&new_name.value) {
                            renamed_pairs.push((old_name.value, new_name.value));
                        }
                    }
                    sqlparser::ast::AlterTableOperation::DropColumn { column_name, .. } => {
                        dropped_cols.push(column_name.value);
                    }
                    _ => {}
                }
            }
        }
    }

    if config.runtime.ddl_policy.rename_column == DdlAction::AutoApply && !renamed_pairs.is_empty()
    {
        for (old_col, new_col) in &renamed_pairs {
            let old_target_default = apply_case(old_col, config.target.case_strategy);
            let new_target_default = apply_case(new_col, config.target.case_strategy);
            for m in &mut meta.effective_field_mappings {
                if m.source_column
                    .as_deref()
                    .is_some_and(|sc| sc.eq_ignore_ascii_case(old_col))
                {
                    if m.target_column.eq_ignore_ascii_case(&old_target_default) {
                        m.target_column = new_target_default.clone();
                    }
                    m.source_column = Some(new_col.clone());
                }
            }
        }
    }

    if config.runtime.ddl_policy.drop_column == DdlAction::AutoApply {
        let cur_names: HashSet<String> = meta
            .source_schema
            .columns
            .iter()
            .map(|c| c.name.to_ascii_lowercase())
            .collect();
        let prev_names: HashSet<String> = prev_columns
            .iter()
            .map(|c| c.name.to_ascii_lowercase())
            .collect();
        meta.effective_field_mappings.retain(|m| {
            let Some(sc) = m
                .source_column
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return true;
            };
            let sc_low = sc.to_ascii_lowercase();
            let explicitly_dropped = dropped_cols.iter().any(|d| d.eq_ignore_ascii_case(sc));
            let vanished_without_rename = prev_names.contains(&sc_low)
                && !cur_names.contains(&sc_low)
                && !renamed_pairs
                    .iter()
                    .any(|(o, _)| o.eq_ignore_ascii_case(sc));
            !(explicitly_dropped || vanished_without_rename)
        });
    }

    if config.runtime.ddl_policy.add_column == DdlAction::AutoApply {
        let prev_names: HashSet<String> = prev_columns
            .iter()
            .map(|c| c.name.to_ascii_lowercase())
            .collect();
        let excluded: &[String] = meta
            .override_cfg
            .as_ref()
            .map(|o| o.excluded_columns.as_slice())
            .unwrap_or(&[]);
        for col in &meta.source_schema.columns {
            let low = col.name.to_ascii_lowercase();
            if prev_names.contains(&low)
                || renamed_pairs
                    .iter()
                    .any(|(_, n)| n.eq_ignore_ascii_case(&col.name))
                || excluded.iter().any(|ex| ex.eq_ignore_ascii_case(&col.name))
            {
                continue;
            }
            let already_mapped = meta.effective_field_mappings.iter().any(|m| {
                m.source_column
                    .as_deref()
                    .is_some_and(|sc| sc.eq_ignore_ascii_case(&col.name))
            });
            if !already_mapped {
                meta.effective_field_mappings.push(FieldMappingItem {
                    source_column: Some(col.name.clone()),
                    source_type: Some(col.raw_column_type.clone()),
                    constant_expr: None,
                    target_column: apply_case(&col.name, config.target.case_strategy),
                    target_type: None,
                    transform: None,
                });
            }
        }
    }
}

/// Parses a binlog `QueryEvent` DDL statement in-memory and returns ONLY the operations affecting
/// tables within this task's scope (or dynamically registered tables / RENAME destinations).
/// Returning an empty vec allows callers to skip expensive Doris flushes and checkpoint fsyncs on
/// out-of-scope database restores and non-schema statements (e.g. `ALTER ... DISABLE/ENABLE KEYS`).
pub(super) fn preview_in_scope_ddl_ops(
    sql: &str,
    default_db: &str,
    target_engine: EngineType,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    scope_matcher: &CompiledScopeMatcher,
    schemas: &SharedSchemas,
) -> Vec<TranslatedDdlOp> {
    let preview_ops = translate_mysql_ddl_with_context(
        sql,
        default_db,
        default_db,
        "",
        target_engine,
        config.target.case_strategy,
        &config.runtime.ddl_policy,
        adv.timestamp_precision,
        Some(&config.target),
        &[],
    );
    if preview_ops.is_empty() {
        return Vec::new();
    }
    let guard = schemas.read().ok();
    preview_ops
        .into_iter()
        .filter(|op| {
            let lkey = table_lookup_key(&op.source_db, &op.source_table);
            let dynamically_registered = guard
                .as_ref()
                .map(|g| g.contains_key(&lkey))
                .unwrap_or(false);
            let rename_dst_in_scope = op
                .new_source_table
                .as_ref()
                .is_some_and(|(ndb, ntbl)| scope_matcher.matches(ndb, ntbl));
            if dynamically_registered {
                return true;
            }
            if !adv.newly_added_table_enabled
                && matches!(
                    op.kind,
                    DdlEventKind::CreateTable | DdlEventKind::RenameTable
                )
            {
                return false;
            }
            scope_matcher.matches(&op.source_db, &op.source_table) || rename_dst_in_scope
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_live_ddl(
    task_id: i64,
    run_id: i64,
    fencing_token: i64,
    default_db: &str,
    sql: &str,
    preview_ops: Vec<TranslatedDdlOp>,
    ddl_pos: &BinlogPosition,
    ddl_tx_gtid: Option<&(String, u64)>,
    source_ds: &DataSourceSpec,
    src_mysql: &MysqlClient,
    target_ds: &DataSourceSpec,
    sink: &RealtimeSinkClient,
    config: &RealtimeTaskConfig,
    adv: &EffectiveAdvancedParams,
    source_row_image: &str,
    scope_matcher: &CompiledScopeMatcher,
    buffers: &SharedBuffers,
    row_skip: &SharedRowSkip,
    schemas: &SharedSchemas,
    checkpoint: &Arc<Mutex<CheckpointState>>,
    persist_lock: &Arc<Mutex<()>>,
    wal: &LocalCheckpointStore,
    metrics: &Arc<SharedMetrics>,
    control_plane: Option<&ControlPlaneClient>,
) -> Result<()> {
    if preview_ops.is_empty() {
        return Ok(());
    }

    // First flush buffered rows using old schema before applying any in-scope DDL
    let pre_flush = flush_all_buffers(
        task_id,
        run_id,
        fencing_token,
        buffers,
        Some(row_skip),
        schemas,
        target_ds,
        sink,
        config,
        adv,
        checkpoint,
        persist_lock,
        wal,
        metrics,
        control_plane,
    )
    .await?;
    if let Some(pos) = pre_flush.committed_pos {
        advance_safe_global_binlog_pos(checkpoint, buffers, &pos).await;
    }

    // For single-table ALTER statements, re-translate with that table's full target schema so
    // Doris MODIFY/CHANGE COLUMN respects key-column restrictions, existing nullability,
    // widen-only type rules, and existing defaults.
    let mut ops = preview_ops;
    if ops.iter().all(|o| {
        o.source_db.eq_ignore_ascii_case(&ops[0].source_db)
            && o.source_table.eq_ignore_ascii_case(&ops[0].source_table)
            && !o.source_table.is_empty()
    }) {
        let lkey = table_lookup_key(&ops[0].source_db, &ops[0].source_table);
        let target_schema_snap = schemas
            .read()
            .ok()
            .and_then(|g| g.get(&lkey).map(|m| m.target_schema.clone()));
        if let Some(ref ts) = target_schema_snap {
            ops = translate_mysql_ddl_with_target_schema(
                sql,
                default_db,
                default_db,
                "",
                target_ds.engine_type,
                config.target.case_strategy,
                &config.runtime.ddl_policy,
                adv.timestamp_precision,
                Some(&config.target),
                &ts.primary_keys,
                Some(ts),
            );
        }
    }

    let mut evolved_tables: Vec<String> = Vec::new();
    let mut isolated_tables: HashSet<String> = HashSet::new();
    for op in ops {
        let lkey = table_lookup_key(&op.source_db, &op.source_table);
        if isolated_tables.contains(&lkey) {
            continue;
        }
        let dynamically_registered = schemas
            .read()
            .ok()
            .map(|g| g.contains_key(&lkey))
            .unwrap_or(false);
        let rename_dst_in_scope = op
            .new_source_table
            .as_ref()
            .is_some_and(|(ndb, ntbl)| scope_matcher.matches(ndb, ntbl));
        if !dynamically_registered
            && !scope_matcher.matches(&op.source_db, &op.source_table)
            && !rename_dst_in_scope
        {
            continue;
        }
        // Skip historical DDLs for tables already ahead of this binlog position (e.g. dynamically
        // added / resnapshotted tables with fresher schema or committed_pos >= ddl_pos) and skip
        // PausedError / Snapshotting / Recovering / deferred tables so their schemas are never
        // mutated out of causal order (CORE-P0-7 / CDC-P1-4 / ENG-06 / ENG-10).
        let (skip_for_cutoff, in_deferred) = {
            let bstate = buffers.lock().await;
            let cutoff_hit = bstate
                .deferred_cutoff_watermarks
                .get(&lkey)
                .is_some_and(|wm| is_tx_already_committed(ddl_tx_gtid, ddl_pos, wm));
            let deferred_present = bstate
                .deferred_snapshotting
                .keys()
                .any(|k| k.eq_ignore_ascii_case(&lkey));
            (cutoff_hit, deferred_present)
        };
        let is_catching_up = row_skip
            .read()
            .ok()
            .is_some_and(|s| s.catching_up_tables.contains(&lkey));
        let skip_for_table_state = skip_for_cutoff
            || in_deferred
            || is_catching_up
            || {
                let cp = checkpoint.lock().await;
                cp.tables
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&lkey))
                    .map(|(_, t)| t)
                    .is_some_and(|t| {
                        should_skip_live_ddl_for_table_stage(t.stage, false)
                            || t.committed_pos
                                .as_ref()
                                .is_some_and(|cpos| is_tx_already_committed(ddl_tx_gtid, ddl_pos, cpos))
                    })
            };
        if skip_for_table_state {
            info!(
                "Skipping historical/paused/recovering DDL {:?} on {}.{} (table already committed/snapshotting/recovering past {:?} or PausedError)",
                op.kind, op.source_db, op.source_table, ddl_pos
            );
            continue;
        }
        let (tdb, ttbl) = resolve_target_names(&op.source_db, &op.source_table, &config.target);
        let mut status = "applied".to_string();
        let mut err_msg: Option<String> = None;
        let mut err_cause_for_isolation: Option<String> = None;
        let mut audited_target_sql = op.target_sql.clone();
        let mut skip_source_evolve = false;

        match op.action {
            DdlAction::Ignore => {
                status = "ignored".to_string();
            }
            DdlAction::ErrorStop => {
                status = "error_stop".to_string();
                err_msg = Some(format!("DDL blocked by ErrorStop policy: {}", op.description));
            }
            DdlAction::AutoApply => {
                // Verify control-plane lease BEFORE executing ANY destructive/schema-changing DDL on sink (ENG-P1-9).
                ensure_lease_valid(control_plane)?;
                if op.kind == DdlEventKind::CreateTable {
                    skip_source_evolve = true;
                    let already_tracked = schemas
                        .read()
                        .ok()
                        .is_some_and(|g| g.contains_key(&lkey))
                        || {
                            let cp = checkpoint.lock().await;
                            let (canon_key, _, _, _) = resolve_canonical_table_key(
                                &cp,
                                schemas,
                                &op.source_db,
                                &op.source_table,
                            );
                            cp.tables.contains_key(&canon_key)
                        };
                    let resolved_source_schema = if !adv.newly_added_table_enabled
                        && !already_tracked
                    {
                        status = "ignored".to_string();
                        err_msg = Some(format!(
                            "已禁用新增表自动接入 (newly_added_table_enabled=false)，已跳过 CREATE TABLE {}.{}",
                            op.source_db, op.source_table
                        ));
                        None
                    } else if let Some(parsed) = parse_mysql_create_table_schema(sql, default_db)
                        .filter(|s| {
                            s.database.eq_ignore_ascii_case(&op.source_db)
                                && s.table.eq_ignore_ascii_case(&op.source_table)
                                && !s.columns.is_empty()
                        })
                    {
                        Some(Ok(parsed))
                    } else {
                        match src_mysql
                            .introspect_table_schema(&op.source_db, &op.source_table)
                            .await
                        {
                            Ok(live) => Some(Ok(live)),
                            Err(e)
                                if is_mysql_source_table_not_found(
                                    &e,
                                    &op.source_db,
                                    &op.source_table,
                                ) =>
                            {
                                let warn_msg = format!(
                                    "消费 CREATE TABLE {}.{} 时无法从 DDL 静态解析列定义且源表已不存在（疑为短命表建后即删或改名），已安全跳过",
                                    op.source_db, op.source_table
                                );
                                warn!("task={}: {}", task_id, warn_msg);
                                if let Some(api) = control_plane {
                                    api.report_log_line(
                                        task_id,
                                        run_id,
                                        fencing_token,
                                        "WARN",
                                        warn_msg.clone(),
                                    )
                                    .await;
                                }
                                status = "ignored".to_string();
                                err_msg = Some(warn_msg);
                                None
                            }
                            Err(e) => Some(Err(e)),
                        }
                    };
                    if let Some(src_res) = resolved_source_schema {
                        let prepare_res = match src_res {
                            Ok(src_schema) => {
                                prepare_table_meta(
                                    src_mysql,
                                    target_ds,
                                    sink,
                                    &op.source_db,
                                    &op.source_table,
                                    config,
                                    adv,
                                    Some(src_schema),
                                    source_row_image,
                                )
                                .await
                            }
                            Err(e) => Err(e),
                        };
                        match prepare_res {
                            Ok(mut meta) => {
                                let same_phys = match sink {
                                    RealtimeSinkClient::Mysql(tgt_mc) => src_mysql
                                        .server_identity()
                                        .await
                                        .ok()
                                        .zip(tgt_mc.server_identity().await.ok())
                                        .map(|(a, b)| a.eq_ignore_ascii_case(&b))
                                        .unwrap_or(false),
                                    _ => false,
                                };
                                validate_realtime_no_self_loop(
                                    source_ds,
                                    target_ds,
                                    same_phys,
                                    &meta.source_db,
                                    &meta.source_table,
                                    &meta.target_db,
                                    &meta.target_table,
                                    scope_matcher,
                                )?;
                                meta.last_ddl_pos = Some(ddl_pos.clone());
                                if let Ok(mut g) = schemas.write() {
                                    g.insert(lkey.clone(), meta.clone());
                                }
                                let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
                                {
                                    let mut cp = checkpoint.lock().await;
                                    let (canon_key, _, _, _) = resolve_canonical_table_key(
                                        &cp,
                                        schemas,
                                        &op.source_db,
                                        &op.source_table,
                                    );
                                    let entry = cp.tables.entry(canon_key).or_insert_with(|| {
                                        TableCheckpointState {
                                            source_db: meta.source_db.clone(),
                                            source_table: meta.source_table.clone(),
                                            target_db: meta.target_db.clone(),
                                            target_table: meta.target_table.clone(),
                                            stage: TableStage::Streaming,
                                            schema_version: 0,
                                            source_columns: scols.clone(),
                                            source_primary_keys: spks.clone(),
                                            ..Default::default()
                                        }
                                    });
                                    entry.target_db = meta.target_db.clone();
                                    entry.target_table = meta.target_table.clone();
                                    entry.source_columns = scols;
                                    entry.source_primary_keys = spks;
                                    entry.schema_version = entry.schema_version.saturating_add(1);
                                }
                            }
                            Err(e) => {
                                let err_s = format_ddl_error_chain(&e);
                                let err_cause = format_ddl_error_cause(&e);
                                if err_s.contains(FATAL_POLICY_PREFIX) {
                                    status = "error_stop".to_string();
                                    err_msg = Some(err_s);
                                } else if evaluate_ddl_error(
                                    config.runtime.ddl_policy.error_policy,
                                    &err_cause,
                                ) == DdlErrorDecision::Ignore
                                {
                                    status = "ignored_error".to_string();
                                    err_msg = Some(err_s);
                                } else {
                                    status = "failed".to_string();
                                    err_msg = Some(err_s);
                                    err_cause_for_isolation = Some(err_cause);
                                }
                            }
                        }
                    }
                } else if op.kind == DdlEventKind::GhostCutOver {
                    skip_source_evolve = true;
                    let prev_src = schemas
                        .read()
                        .ok()
                        .and_then(|g| g.get(&lkey).map(|m| m.source_schema.clone()));
                    match apply_ghost_cutover_diff(
                        src_mysql,
                        target_ds,
                        sink,
                        &op.source_db,
                        &op.source_table,
                        &tdb,
                        &ttbl,
                        prev_src.as_ref(),
                        config,
                        adv,
                        source_row_image,
                    )
                    .await
                    {
                        Ok(mut meta) => {
                            meta.last_ddl_pos = Some(ddl_pos.clone());
                            let (scols, spks) = table_schema_to_saved_cols(&meta.source_schema);
                            if let Ok(mut g) = schemas.write() {
                                g.insert(lkey.clone(), meta);
                            }
                            let mut cp = checkpoint.lock().await;
                            let (canon_key, _, _, _) = resolve_canonical_table_key(
                                &cp,
                                schemas,
                                &op.source_db,
                                &op.source_table,
                            );
                            if let Some(t) = cp.tables.get_mut(&canon_key) {
                                t.source_columns = scols;
                                t.source_primary_keys = spks;
                                t.schema_version = t.schema_version.saturating_add(1);
                            }
                        }
                        Err(e) => {
                            let err_s = format_ddl_error_chain(&e);
                            let err_cause = format_ddl_error_cause(&e);
                            if err_s.contains(FATAL_POLICY_PREFIX) {
                                status = "error_stop".to_string();
                                err_msg = Some(err_s);
                            } else if evaluate_ddl_error(
                                config.runtime.ddl_policy.error_policy,
                                &err_cause,
                            ) == DdlErrorDecision::Ignore
                            {
                                status = "ignored_error".to_string();
                                err_msg = Some(err_s);
                            } else {
                                status = "failed".to_string();
                                err_msg = Some(err_s);
                                err_cause_for_isolation = Some(err_cause);
                            }
                        }
                    }
                } else if op.kind == DdlEventKind::RenameTable
                    && !adv.newly_added_table_enabled
                    && !schemas
                        .read()
                        .ok()
                        .is_some_and(|g| g.contains_key(&lkey))
                    && !{
                        let cp = checkpoint.lock().await;
                        let (canon_key, _, _, _) = resolve_canonical_table_key(
                            &cp,
                            schemas,
                            &op.source_db,
                            &op.source_table,
                        );
                        cp.tables.contains_key(&canon_key)
                    }
                {
                    skip_source_evolve = true;
                    status = "ignored".to_string();
                    err_msg = Some(format!(
                        "已禁用新增表自动接入 (newly_added_table_enabled=false)，已跳过未追踪表 RENAME TABLE {}.{}",
                        op.source_db, op.source_table
                    ));
                } else if let Some(target_sql) = op.target_sql.as_deref() {
                    let (exec_res, executed_sql) = execute_ddl_with_doris_fallbacks(
                        sink,
                        target_ds.engine_type,
                        &op.kind,
                        &tdb,
                        &ttbl,
                        target_sql,
                    )
                    .await;
                    audited_target_sql = Some(executed_sql.clone());
                    match exec_res {
                        Ok(false) => {
                            status = "skipped_unsupported".to_string();
                            err_msg = Some(format!(
                                "目标数据源引擎 ({:?}) 不支持执行在线 DDL: {}",
                                target_ds.engine_type, op.description
                            ));
                        }
                        Ok(true) => {
                            if op.kind == DdlEventKind::DropTable {
                                skip_source_evolve = true;
                                let mut cp = checkpoint.lock().await;
                                let (canon_key, _, _, _) = resolve_canonical_table_key(
                                    &cp,
                                    schemas,
                                    &op.source_db,
                                    &op.source_table,
                                );
                                if let Ok(mut g) = schemas.write() {
                                    g.remove(&lkey);
                                }
                                cp.tables.remove(&canon_key);
                                sync_row_skip_from_checkpoint(row_skip, &cp);
                            } else if op.kind == DdlEventKind::RenameTable {
                                skip_source_evolve = true;
                                let (old_schema_existed, old_cp) = {
                                    let mut cp = checkpoint.lock().await;
                                    let (canon_key, _, _, _) = resolve_canonical_table_key(
                                        &cp,
                                        schemas,
                                        &op.source_db,
                                        &op.source_table,
                                    );
                                    let removed_schema = schemas
                                        .write()
                                        .ok()
                                        .and_then(|mut g| g.remove(&lkey))
                                        .is_some();
                                    (removed_schema, cp.tables.remove(&canon_key))
                                };
                                let old_was_tracked = old_schema_existed || old_cp.is_some();
                                if let Some((new_db, new_tbl)) = op.new_source_table.as_ref() {
                                    if scope_matcher.matches(new_db, new_tbl)
                                        && (old_was_tracked || adv.newly_added_table_enabled)
                                    {
                                        match prepare_table_meta(
                                            src_mysql,
                                            target_ds,
                                            sink,
                                            new_db,
                                            new_tbl,
                                            config,
                                            adv,
                                            None,
                                            source_row_image,
                                        )
                                        .await
                                        {
                                            Ok(mut new_meta) => {
                                                new_meta.last_ddl_pos = Some(ddl_pos.clone());
                                                let new_lkey = table_lookup_key(new_db, new_tbl);
                                                let (scols, spks) = table_schema_to_saved_cols(
                                                    &new_meta.source_schema,
                                                );
                                                if let Ok(mut g) = schemas.write() {
                                                    g.insert(new_lkey, new_meta.clone());
                                                }
                                                let mut next_cp = old_cp.unwrap_or_else(|| {
                                                    TableCheckpointState {
                                                        source_db: new_meta.source_db.clone(),
                                                        source_table: new_meta.source_table.clone(),
                                                        target_db: new_meta.target_db.clone(),
                                                        target_table: new_meta.target_table.clone(),
                                                        stage: TableStage::Streaming,
                                                        schema_version: 1,
                                                        ..Default::default()
                                                    }
                                                });
                                                next_cp.source_db = new_meta.source_db;
                                                next_cp.source_table = new_meta.source_table;
                                                next_cp.target_db = new_meta.target_db;
                                                next_cp.target_table = new_meta.target_table;
                                                next_cp.source_columns = scols;
                                                next_cp.source_primary_keys = spks;
                                                next_cp.schema_version =
                                                    next_cp.schema_version.saturating_add(1);
                                                let mut cp = checkpoint.lock().await;
                                                let (canon_new_key, _, _, _) =
                                                    resolve_canonical_table_key(
                                                        &cp, schemas, new_db, new_tbl,
                                                    );
                                                cp.tables.insert(canon_new_key, next_cp);
                                                sync_row_skip_from_checkpoint(row_skip, &cp);
                                            }
                                            Err(e) => {
                                                let err_cause = format_ddl_error_cause(&e);
                                                let err_s = format!(
                                                    "RENAME TABLE 目标新表 {}.{} 元数据刷新失败: {}",
                                                    new_db,
                                                    new_tbl,
                                                    format_ddl_error_chain(&e)
                                                );
                                                if err_s.contains(FATAL_POLICY_PREFIX) {
                                                    status = "error_stop".to_string();
                                                    err_msg = Some(err_s);
                                                } else if evaluate_ddl_error(
                                                    config.runtime.ddl_policy.error_policy,
                                                    &err_cause,
                                                ) == DdlErrorDecision::Ignore
                                                {
                                                    status = "ignored_error".to_string();
                                                    err_msg = Some(err_s);
                                                } else {
                                                    status = "failed".to_string();
                                                    err_msg = Some(err_s);
                                                    err_cause_for_isolation = Some(err_cause);
                                                }
                                            }
                                        }
                                    } else {
                                        let cp = checkpoint.lock().await;
                                        sync_row_skip_from_checkpoint(row_skip, &cp);
                                    }
                                }
                            } else {
                                // Refresh target_schema only; NEVER overwrite source_schema with live
                                // future source DDL while replaying older binlog events (CDC-P1-4).
                                let refreshed_tgt =
                                    introspect_sink_table_schema(sink, &tdb, &ttbl).await;
                                if let Some(ts) = refreshed_tgt {
                                    let is_uniq = ts.is_doris_unique();
                                    if let Ok(mut g) = schemas.write() {
                                        if let Some(m) = g.get_mut(&lkey) {
                                            m.target_schema = ts;
                                            m.target_is_unique = is_uniq;
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            let err_text = format_ddl_error_chain(&e);
                            let err_cause = format_ddl_error_cause(&e);
                            // Allow idempotent crash-replay recovery even under default `AllError` when
                            // live target schema confirms the DDL effect is already present on target
                            // (prevents permanent exit-42 deadlock on crash between DDL execute and checkpoint save).
                            let rename_table_idempotent = if op.kind == DdlEventKind::RenameTable
                                && is_rename_table_replay_error(&err_cause)
                            {
                                if let Some((new_db, new_tbl)) = op.new_source_table.as_ref() {
                                    let (new_tdb, new_ttbl) =
                                        resolve_target_names(new_db, new_tbl, &config.target);
                                    let old_exists =
                                        introspect_sink_table_schema(sink, &tdb, &ttbl)
                                            .await
                                            .is_some();
                                    let new_exists =
                                        introspect_sink_table_schema(sink, &new_tdb, &new_ttbl)
                                            .await
                                            .is_some();
                                    !old_exists && new_exists
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            let (state_confirmed, refreshed_tgt) = if rename_table_idempotent {
                                (true, None)
                            } else {
                                confirm_ddl_idempotent_replay_on_sink(
                                    sink,
                                    &op.kind,
                                    &tdb,
                                    &ttbl,
                                    &executed_sql,
                                    &err_cause,
                                )
                                .await
                            };
                            if state_confirmed {
                                warn!(
                                    "DDL {:?} on {}.{} already applied on target during replay ({}); refreshing target_schema and continuing point-in-time source evolution",
                                    op.kind, op.source_db, op.source_table, err_text
                                );
                                if op.kind == DdlEventKind::DropTable {
                                    skip_source_evolve = true;
                                    if let Ok(mut g) = schemas.write() {
                                        g.remove(&lkey);
                                    }
                                    let mut cp = checkpoint.lock().await;
                                    let (canon_key, _, _, _) = resolve_canonical_table_key(
                                        &cp,
                                        schemas,
                                        &op.source_db,
                                        &op.source_table,
                                    );
                                    cp.tables.remove(&canon_key);
                                    sync_row_skip_from_checkpoint(row_skip, &cp);
                                    status = "applied_idempotent".to_string();
                                    err_msg = Some(err_text);
                                } else if op.kind == DdlEventKind::RenameTable {
                                    skip_source_evolve = true;
                                    let old_schema_existed = schemas
                                        .write()
                                        .ok()
                                        .and_then(|mut g| g.remove(&lkey))
                                        .is_some();
                                    let old_cp = {
                                        let mut cp = checkpoint.lock().await;
                                        let (canon_key, _, _, _) = resolve_canonical_table_key(
                                            &cp,
                                            schemas,
                                            &op.source_db,
                                            &op.source_table,
                                        );
                                        cp.tables.remove(&canon_key)
                                    };
                                    let old_was_tracked = old_schema_existed || old_cp.is_some();
                                    let mut rename_meta_err: Option<(String, String)> = None;
                                    if let Some((new_db, new_tbl)) = op.new_source_table.as_ref() {
                                        if scope_matcher.matches(new_db, new_tbl)
                                            && (old_was_tracked || adv.newly_added_table_enabled)
                                        {
                                            match prepare_table_meta(
                                                src_mysql,
                                                target_ds,
                                                sink,
                                                new_db,
                                                new_tbl,
                                                config,
                                                adv,
                                                None,
                                                source_row_image,
                                            )
                                            .await
                                            {
                                                Ok(mut new_meta) => {
                                                    new_meta.last_ddl_pos = Some(ddl_pos.clone());
                                                    let new_lkey = table_lookup_key(new_db, new_tbl);
                                                    let (scols, spks) = table_schema_to_saved_cols(
                                                        &new_meta.source_schema,
                                                    );
                                                    if let Ok(mut g) = schemas.write() {
                                                        g.insert(new_lkey, new_meta.clone());
                                                    }
                                                    let mut next_cp = old_cp.unwrap_or_else(|| {
                                                        TableCheckpointState {
                                                            source_db: new_meta.source_db.clone(),
                                                            source_table: new_meta.source_table.clone(),
                                                            target_db: new_meta.target_db.clone(),
                                                            target_table: new_meta.target_table.clone(),
                                                            stage: TableStage::Streaming,
                                                            schema_version: 1,
                                                            ..Default::default()
                                                        }
                                                    });
                                                    next_cp.source_db = new_meta.source_db;
                                                    next_cp.source_table = new_meta.source_table;
                                                    next_cp.target_db = new_meta.target_db;
                                                    next_cp.target_table = new_meta.target_table;
                                                    next_cp.source_columns = scols;
                                                    next_cp.source_primary_keys = spks;
                                                    next_cp.schema_version =
                                                        next_cp.schema_version.saturating_add(1);
                                                    let mut cp = checkpoint.lock().await;
                                                    let (canon_new_key, _, _, _) =
                                                        resolve_canonical_table_key(
                                                            &cp,
                                                            schemas,
                                                            &next_cp.source_db,
                                                            &next_cp.source_table,
                                                        );
                                                    cp.tables.insert(canon_new_key, next_cp);
                                                    sync_row_skip_from_checkpoint(row_skip, &cp);
                                                }
                                                Err(e) => {
                                                    rename_meta_err = Some((
                                                        format!(
                                                            "RENAME TABLE 幂等恢复刷新目标新表 {}.{} 失败: {}",
                                                            new_db,
                                                            new_tbl,
                                                            format_ddl_error_chain(&e)
                                                        ),
                                                        format_ddl_error_cause(&e),
                                                    ));
                                                }
                                            }
                                        } else {
                                            let cp = checkpoint.lock().await;
                                            sync_row_skip_from_checkpoint(row_skip, &cp);
                                        }
                                    }
                                    if let Some((err_s, err_c)) = rename_meta_err {
                                        if err_s.contains(FATAL_POLICY_PREFIX) {
                                            status = "error_stop".to_string();
                                        } else if evaluate_ddl_error(
                                            config.runtime.ddl_policy.error_policy,
                                            &err_c,
                                        ) == DdlErrorDecision::Ignore
                                        {
                                            status = "ignored_error".to_string();
                                        } else {
                                            status = "failed".to_string();
                                            err_cause_for_isolation = Some(err_c);
                                        }
                                        err_msg = Some(err_s);
                                    } else {
                                        status = "applied_idempotent".to_string();
                                        err_msg = Some(err_text);
                                    }
                                } else {
                                    if let Some(ts) = refreshed_tgt {
                                        let is_uniq = ts.is_doris_unique();
                                        if let Ok(mut g) = schemas.write() {
                                            if let Some(m) = g.get_mut(&lkey) {
                                                m.target_schema = ts;
                                                m.target_is_unique = is_uniq;
                                            }
                                        }
                                    }
                                    status = "applied_idempotent".to_string();
                                    err_msg = Some(err_text);
                                }
                            } else {
                                // Trailing DDL on an unregistered ephemeral table that already
                                // vanished on BOTH source MySQL and target sink (e.g. `CREATE TABLE
                                // tmp LIKE t -> ALTER TABLE tmp -> DROP TABLE tmp`) can be skipped
                                // safely without ever masking a missing target table for live tables.
                                let vanished_ephemeral = !dynamically_registered
                                    && is_missing_table_error(&err_cause.to_ascii_lowercase())
                                    && match src_mysql
                                        .introspect_table_schema(&op.source_db, &op.source_table)
                                        .await
                                    {
                                        Err(src_err) => is_mysql_source_table_not_found(
                                            &src_err,
                                            &op.source_db,
                                            &op.source_table,
                                        ),
                                        Ok(_) => false,
                                    };
                                if vanished_ephemeral {
                                    skip_source_evolve = true;
                                    let warn_msg = format!(
                                        "目标表与源表 {}.{} 均已不存在且未注册（疑为已跳过短命表的后续 DDL {:?}），已安全忽略: {}",
                                        op.source_db, op.source_table, op.kind, err_text
                                    );
                                    warn!("task={}: {}", task_id, warn_msg);
                                    if let Some(api) = control_plane {
                                        api.report_log_line(
                                            task_id,
                                            run_id,
                                            fencing_token,
                                            "WARN",
                                            warn_msg.clone(),
                                        )
                                        .await;
                                    }
                                    status = "ignored".to_string();
                                    err_msg = Some(warn_msg);
                                } else {
                                    let decision = evaluate_ddl_error(
                                        config.runtime.ddl_policy.error_policy,
                                        &err_cause,
                                    );
                                    if decision == DdlErrorDecision::Ignore {
                                        status = "ignored_error".to_string();
                                        err_msg = Some(err_text);
                                    } else {
                                        status = "failed".to_string();
                                        err_msg = Some(err_text);
                                        err_cause_for_isolation = Some(err_cause);
                                    }
                                }
                            }
                        }
                    }
                } else if op.kind == DdlEventKind::UnparsedAlter {
                    // Never silently report unparsed ALTER TABLE as "applied" while source ordinals drift
                    let reason = format!(
                        "无法解析的 ALTER TABLE 语句（可能导致后续 binlog 列序错位）: {}",
                        op.description
                    );
                    if config.runtime.ddl_policy.error_policy == DdlErrorPolicy::IgnoreAll {
                        status = "ignored_error".to_string();
                        err_msg = Some(reason);
                    } else {
                        status = "failed".to_string();
                        err_cause_for_isolation = Some(reason.clone());
                        err_msg = Some(reason);
                    }
                } else {
                    // AutoApply op with `target_sql: None` (unsupported engine/DDL) must NOT be audited as "applied".
                    status = "skipped_unsupported".to_string();
                    err_msg = Some(format!(
                        "目标数据源引擎 ({:?}) 未生成可执行 DDL: {}",
                        target_ds.engine_type, op.description
                    ));
                }
            }
        }

        if status == "failed" {
            let raw_err = err_msg.as_deref().unwrap_or("");
            let cause_str = err_cause_for_isolation.as_deref().unwrap_or(raw_err);
            if should_isolate_table_on_ddl_failure(
                op.action,
                &op.source_db,
                &op.source_table,
                cause_str,
                raw_err,
            ) {
                let isolation_msg = format!(
                    "DDL ({:?}) 执行失败，已自动隔离该单表（其他表不受影响继续同步）；请核对表结构后在「同步表进度」点击「重跑全量」重建目标表并恢复。原因：{}",
                    op.kind, raw_err
                );
                isolate_table_after_ddl_failure(
                    &op.source_db,
                    &op.source_table,
                    &tdb,
                    &ttbl,
                    isolation_msg.clone(),
                    schemas,
                    buffers,
                    row_skip,
                    checkpoint,
                )
                .await;
                error!(
                    "task={}: isolated table {}.{} into PausedError after {:?} DDL failure: {}",
                    task_id, op.source_db, op.source_table, op.kind, raw_err
                );
                if let Some(api) = control_plane {
                    api.report_log_line(
                        task_id,
                        run_id,
                        fencing_token,
                        "ERROR",
                        format!(
                            "单表 {}.{} 执行 {:?} DDL 失败已自动隔离并触发告警（其余表继续正常同步），请在「同步表进度」点击「重跑全量」重建该表：{}",
                            op.source_db, op.source_table, op.kind, raw_err
                        ),
                    )
                    .await;
                }
                status = "paused_isolated".to_string();
                err_msg = Some(isolation_msg);
                skip_source_evolve = true;
                evolved_tables.retain(|k| k != &lkey);
                isolated_tables.insert(lkey.clone());
            }
        }

        if let Some(api) = control_plane {
            let _ = api
                .report_ddl_audit(&DdlAuditReport {
                    task_id,
                    fencing_token,
                    source_db: op.source_db.clone(),
                    source_table: op.source_table.clone(),
                    ddl_type: format!("{:?}", op.kind),
                    source_ddl: sql.to_string(),
                    target_ddl: audited_target_sql,
                    policy_applied: format!("{:?}", op.action),
                    status: status.clone(),
                    error_message: err_msg.clone(),
                })
                .await;
        }

        if status == "failed" || status == "error_stop" {
            return Err(anyhow!(
                "{} DDL synchronization halted on {}.{}: {}",
                FATAL_POLICY_PREFIX,
                op.source_db,
                op.source_table,
                err_msg.unwrap_or_default()
            ));
        }

        if !skip_source_evolve && !evolved_tables.contains(&lkey) {
            evolved_tables.push(lkey);
        }
    }

    // Evolve cached source_schema strictly at this binlog DDL's point in time (covers both
    // AutoApply and Ignore actions so subsequent binlog rows decode exact column ordinals)
    // AND persist the evolved column definitions into checkpoint for crash-safe restarts (P0-3).
    if !evolved_tables.is_empty() {
        let mut updated_schemas: Vec<(String, String, TableSchema)> = Vec::new();
        if let Ok(mut g) = schemas.write() {
            for lkey in evolved_tables {
                if let Some(meta) = g.get_mut(&lkey) {
                    let prev_cols = meta.source_schema.columns.clone();
                    if evolve_source_schema_from_mysql_ddl(&mut meta.source_schema, sql, default_db) {
                        meta.last_ddl_pos = Some(ddl_pos.clone());
                        sync_effective_field_mappings_after_ddl(
                            meta, &prev_cols, sql, default_db, config,
                        );
                        updated_schemas.push((
                            meta.source_db.clone(),
                            meta.source_table.clone(),
                            meta.source_schema.clone(),
                        ));
                    }
                }
            }
        }
        if !updated_schemas.is_empty() {
            let mut cp = checkpoint.lock().await;
            for (sdb, stbl, evolved) in updated_schemas {
                let (canon_key, _, _, _) = resolve_canonical_table_key(&cp, schemas, &sdb, &stbl);
                if let Some(t) = cp.tables.get_mut(&canon_key) {
                    let (scols, spks) = table_schema_to_saved_cols(&evolved);
                    t.source_columns = scols;
                    t.source_primary_keys = spks;
                    t.schema_version = t.schema_version.saturating_add(1);
                }
            }
        }
    }

    if !isolated_tables.is_empty() {
        persist_checkpoint_locked(checkpoint, persist_lock, wal, control_plane).await?;
        if let Err(e) = report_runtime_status_locked(
            task_id,
            run_id,
            fencing_token,
            "running_incremental",
            metrics,
            checkpoint,
            None,
            control_plane,
        )
        .await
        {
            if format!("{:#}", e).contains("FENCING_CONFLICT") {
                return Err(e);
            }
            warn!(
                "task={}: immediate runtime status report after table DDL isolation failed: {}",
                task_id, e
            );
        }
    }

    Ok(())
}

