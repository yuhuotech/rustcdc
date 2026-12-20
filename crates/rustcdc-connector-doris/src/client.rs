use anyhow::{anyhow, Context, Result};
use mysql_async::consts::{ColumnFlags, ColumnType};
use mysql_async::prelude::*;
use mysql_async::{Column, OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, SslOpts, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};
use rustcdc_protocol::{CellValue, DataSourceSpec, EffectiveAdvancedParams, RowRecord};
use rustcdc_schema::{ColumnSchema, TableSchema};

fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Safely quotes a Doris SQL single-quoted string literal using MySQL/Doris backslash escaping.
/// Used to execute Doris metadata queries over the standard text protocol (`COM_QUERY`) instead of
/// server-side prepared statements (`COM_STMT_PREPARE`), avoiding Apache Doris 2.x/3.0.x wire
/// protocol issues (#37690 / #46386) where `COM_STMT_PREPARE_OK` is shorter than 12 bytes.
pub(crate) fn quote_doris_sql_string(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('\'');
    for ch in input.chars() {
        match ch {
            '\x00' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            '\x1a' => out.push_str("\\Z"),
            _ => out.push(ch),
        }
    }
    out.push('\'');
    out
}

/// Identifies transient Doris BE memory-pressure SQL errors that Doris explicitly advises retrying.
pub(crate) fn is_retryable_doris_sql_error(err: &mysql_async::Error) -> bool {
    match err {
        mysql_async::Error::Server(se) => is_retryable_doris_sql_message(&se.message),
        _ => false,
    }
}

pub(crate) fn is_retryable_doris_sql_message(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("mem_limit_exceeded")
        || lower.contains("memory limit exceeded")
        || lower.contains("execute again after enough memory")
        || lower.contains("process has no memory available")
}

/// Splits multi-statement SQL scripts on `;` while respecting single/double/backtick quotes,
/// `#` / `--` line comments, and `/* ... */` block comments (preserving `/*+ ... */` optimizer
/// hints and `/*! ... */` conditional comments verbatim).
fn split_sql_statements(raw_sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let bytes = raw_sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut preserve_block_comment = false;

    while i < len {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
                cur.push('\n');
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if b == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                in_block_comment = false;
                if preserve_block_comment {
                    cur.push_str("*/");
                    preserve_block_comment = false;
                } else {
                    cur.push(' ');
                }
                i += 2;
                continue;
            }
            let ch = raw_sql[i..].chars().next().unwrap();
            if preserve_block_comment {
                cur.push(ch);
            }
            i += ch.len_utf8();
            continue;
        }
        if in_single {
            let ch = raw_sql[i..].chars().next().unwrap();
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                cur.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'\'' {
                if i < len && bytes[i] == b'\'' {
                    cur.push('\'');
                    i += 1;
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            let ch = raw_sql[i..].chars().next().unwrap();
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && i < len {
                let next_ch = raw_sql[i..].chars().next().unwrap();
                cur.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == b'"' {
                if i < len && bytes[i] == b'"' {
                    cur.push('"');
                    i += 1;
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if in_backtick {
            let ch = raw_sql[i..].chars().next().unwrap();
            cur.push(ch);
            i += ch.len_utf8();
            if b == b'`' {
                if i < len && bytes[i] == b'`' {
                    cur.push('`');
                    i += 1;
                } else {
                    in_backtick = false;
                }
            }
            continue;
        }

        if b == b'#' {
            in_line_comment = true;
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-'
            && (i + 2 == len || bytes[i + 2].is_ascii_whitespace())
        {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            in_block_comment = true;
            preserve_block_comment = i + 2 < len && matches!(bytes[i + 2], b'!' | b'+');
            if preserve_block_comment {
                cur.push_str("/*");
            }
            i += 2;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            cur.push('\'');
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            cur.push('"');
            i += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            cur.push('`');
            i += 1;
            continue;
        }
        if b == b';' {
            let trimmed = cur.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_string());
            }
            cur.clear();
            i += 1;
            continue;
        }
        let ch = raw_sql[i..].chars().next().unwrap();
        cur.push(ch);
        i += ch.len_utf8();
    }
    let tail = cur.trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

#[derive(Clone)]
pub struct DorisSqlClient {
    pool: Pool,
    ds: DataSourceSpec,
    query_timeout_secs: u64,
    session_sqls: Vec<String>,
    detected_replication_num: Arc<OnceCell<Option<u32>>>,
    ensured_databases: Arc<std::sync::Mutex<HashSet<String>>>,
}

#[derive(Debug, Clone)]
pub struct ChunkRange {
    pub chunk_id: u64,
    pub where_clause: Option<String>,
}

impl DorisSqlClient {
    pub fn connect(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let pool_opts = PoolOpts::default()
            .with_constraints(PoolConstraints::new(0, 8).unwrap())
            .with_inactive_connection_ttl(Duration::from_secs(60))
            .with_reset_connection(false);
        let mut init_sqls = vec!["SET NAMES utf8mb4".to_string()];
        for s in &adv.session_sqls {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                init_sqls.push(trimmed.to_string());
            }
        }
        let mut builder = OptsBuilder::default()
            .ip_or_hostname(ds.host.clone())
            .tcp_port(ds.port)
            .user(Some(ds.username.clone()))
            .pass(Some(ds.password.clone()))
            .prefer_socket(false)
            .stmt_cache_size(0)
            .tcp_keepalive(Some(30_000u32))
            .init(init_sqls)
            .pool_opts(pool_opts);
        if ds.verify_ssl {
            builder = builder.ssl_opts(SslOpts::default());
        }
        let pool = Pool::new(builder);
        Ok(Self {
            pool,
            ds: ds.clone(),
            query_timeout_secs: adv.query_timeout_secs,
            session_sqls: adv.session_sqls.clone(),
            detected_replication_num: Arc::new(OnceCell::new()),
            ensured_databases: Arc::new(std::sync::Mutex::new(HashSet::new())),
        })
    }

    /// Resolves effective Doris `replication_num` for auto-created tables.
    /// Uses `get_or_try_init` so transient connect/query failures are NEVER permanently cached.
    /// Checks TOTAL configured BE count (not just currently-alive BEs) so a production 3-BE cluster
    /// with 1 temporarily down BE never permanently downgrades newly auto-created tables to 2 replicas.
    pub async fn detect_effective_replication_num(&self, configured: Option<u32>) -> Option<u32> {
        if let Some(n) = configured {
            return Some(n);
        }
        match self
            .detected_replication_num
            .get_or_try_init(|| async {
                let mut conn = self.get_initialized_conn().await?;
                let rows = conn.query::<Row, _>("SHOW BACKENDS").await?;
                let total_backends = rows.len();
                if total_backends > 0 && total_backends < 3 {
                    info!(
                        "Detected Doris cluster with {} total BE node(s) (<3); auto-setting replication_num={} for auto-created tables",
                        total_backends, total_backends
                    );
                    Ok::<Option<u32>, anyhow::Error>(Some(total_backends as u32))
                } else {
                    Ok(None)
                }
            })
            .await
        {
            Ok(v) => *v,
            Err(e) => {
                warn!("SHOW BACKENDS probe failed (will retry on next table creation): {}", e);
                None
            }
        }
    }

    pub async fn get_initialized_conn(&self) -> Result<mysql_async::Conn> {
        let conn = tokio::time::timeout(Duration::from_secs(20), self.pool.get_conn())
            .await
            .map_err(|_| {
                anyhow!(
                    "Doris SQL connect timed out after 20s: {}:{}",
                    self.ds.host,
                    self.ds.port
                )
            })?
            .context("Doris SQL connect failed")?;
        let _ = &self.session_sqls;
        Ok(conn)
    }

    async fn query_rows_with_retry(&self, sql: &str, op_desc: &str) -> Result<Vec<Row>> {
        const MAX_ATTEMPTS: usize = 3;
        let mut backoff_secs = 1u64;
        for attempt in 1..=MAX_ATTEMPTS {
            let mut conn = self.get_initialized_conn().await?;
            match conn.query::<Row, _>(sql).await {
                Ok(rows) => return Ok(rows),
                Err(err) if attempt < MAX_ATTEMPTS && is_retryable_doris_sql_error(&err) => {
                    warn!(
                        "Doris {} hit transient BE memory error (attempt {}/{}): {}; retrying in {}s",
                        op_desc, attempt, MAX_ATTEMPTS, err, backoff_secs
                    );
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(4);
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("Doris {} failed", op_desc));
                }
            }
        }
        unreachable!("loop always returns on final attempt")
    }

    async fn query_first_row_with_retry(&self, sql: &str, op_desc: &str) -> Result<Option<Row>> {
        const MAX_ATTEMPTS: usize = 3;
        let mut backoff_secs = 1u64;
        for attempt in 1..=MAX_ATTEMPTS {
            let mut conn = self.get_initialized_conn().await?;
            match conn.query_first::<Row, _>(sql).await {
                Ok(row) => return Ok(row),
                Err(err) if attempt < MAX_ATTEMPTS && is_retryable_doris_sql_error(&err) => {
                    warn!(
                        "Doris {} hit transient BE memory error (attempt {}/{}): {}; retrying in {}s",
                        op_desc, attempt, MAX_ATTEMPTS, err, backoff_secs
                    );
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(4);
                }
                Err(err) => {
                    return Err(err).with_context(|| format!("Doris {} failed", op_desc));
                }
            }
        }
        unreachable!("loop always returns on final attempt")
    }

    /// Returns a stable physical cluster fingerprint derived from `SHOW FRONTENDS` so aliased
    /// hostnames/IPs/VIPs pointing to the same Doris cluster are reliably identified (P0-1).
    pub async fn cluster_identity(&self) -> Result<String> {
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<Row> = conn
            .query("SHOW FRONTENDS")
            .await
            .context("Doris SHOW FRONTENDS failed")?;
        let mut endpoints: Vec<String> = Vec::new();
        for r in rows {
            let cols = r.columns_ref();
            let host = cols
                .iter()
                .position(|c| c.name_str().eq_ignore_ascii_case("Host") || c.name_str().eq_ignore_ascii_case("IP"))
                .and_then(|i| r.get_opt::<String, usize>(i).and_then(|res| res.ok()))
                .unwrap_or_default();
            let edit_port = cols
                .iter()
                .position(|c| c.name_str().eq_ignore_ascii_case("EditLogPort"))
                .and_then(|i| {
                    r.get_opt::<String, usize>(i)
                        .and_then(|res| res.ok())
                        .or_else(|| r.get_opt::<i64, usize>(i).and_then(|res| res.ok()).map(|n| n.to_string()))
                })
                .unwrap_or_default();
            if !host.is_empty() {
                endpoints.push(format!("{}:{}", host.trim().to_ascii_lowercase(), edit_port.trim()));
            }
        }
        endpoints.sort();
        endpoints.dedup();
        if endpoints.is_empty() {
            Ok(format!("doris:{}:{}", self.ds.host.to_ascii_lowercase(), self.ds.port))
        } else {
            Ok(format!("doris:{}", endpoints.join(",")))
        }
    }

    pub async fn list_databases(&self) -> Result<Vec<String>> {
        let rows = self
            .query_rows_with_retry("SHOW DATABASES", "SHOW DATABASES")
            .await?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(db) = row_opt_str(&row, 0) {
                if !matches!(
                    db.to_ascii_lowercase().as_str(),
                    "information_schema" | "__internal_schema" | "mysql"
                ) {
                    out.push(db);
                }
            }
        }
        Ok(out)
    }

    pub async fn list_tables(&self, database: &str) -> Result<Vec<String>> {
        let sql = format!("SHOW TABLES FROM `{}`", database.replace('`', "``"));
        let rows = self
            .query_rows_with_retry(&sql, &format!("SHOW TABLES FROM `{}`", database))
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(tbl) = row_opt_str(&row, 0) {
                if !tbl.is_empty() {
                    out.push(tbl);
                }
            }
        }
        out.sort();
        Ok(out)
    }

    pub fn ds(&self) -> &DataSourceSpec {
        &self.ds
    }

    pub async fn ping(&self) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        let _: Option<i64> = conn.query_first("SELECT 1").await?;
        Ok(())
    }

    pub async fn query_scalar_string(&self, sql: &str) -> Result<Option<String>> {
        let mut conn = self.get_initialized_conn().await?;
        let val: Option<String> = conn.query_first(sql).await?;
        Ok(val)
    }

    pub async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<String> = conn.query(sql).await?;
        Ok(rows)
    }

    pub async fn query_records(&self, sql: &str) -> Result<Vec<rustcdc_protocol::RowRecord>> {
        let rows = self.query_rows_with_retry(sql, "query_records").await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let cols_meta = row.columns_ref();
            let mut columns = Vec::with_capacity(cols_meta.len());
            let mut values = Vec::with_capacity(cols_meta.len());
            for (i, cm) in cols_meta.iter().enumerate() {
                columns.push(cm.name_str().to_string());
                let cell = match row_opt_str(&row, i) {
                    Some(s) => rustcdc_protocol::CellValue::String(s),
                    None => rustcdc_protocol::CellValue::Null,
                };
                values.push(cell);
            }
            out.push(rustcdc_protocol::RowRecord { columns, values });
        }
        Ok(out)
    }

    pub async fn ensure_database(&self, database: &str) -> Result<()> {
        let key = database.to_ascii_lowercase();
        if self
            .ensured_databases
            .lock()
            .map(|g| g.contains(&key))
            .unwrap_or(false)
        {
            return Ok(());
        }
        let mut conn = self.get_initialized_conn().await?;
        let sql = format!("CREATE DATABASE IF NOT EXISTS `{}`", database.replace('`', "``"));
        conn.query_drop(sql)
            .await
            .with_context(|| format!("ensure Doris database `{}` failed", database))?;
        if let Ok(mut g) = self.ensured_databases.lock() {
            g.insert(key);
        }
        Ok(())
    }

    pub async fn execute_sql(&self, sql: &str) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        conn.query_drop(sql)
            .await
            .with_context(|| format!("Doris SQL failed: {}", truncate_chars(sql, 300)))
    }

    pub async fn execute_statements(&self, raw_sql: &str) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        for s in split_sql_statements(raw_sql) {
            conn.query_drop(&s)
                .await
                .with_context(|| format!("Doris statement failed: {}", truncate_chars(&s, 200)))?;
        }
        Ok(())
    }

    /// Captures the latest `SHOW ALTER TABLE COLUMN` JobId prior to executing a new ALTER,
    /// preventing historical `CANCELLED` jobs from causing false failures under `light_schema_change`.
    /// Fetches top 10 rows by `CreateTime DESC` and selects maximum numeric `JobId` so 1-second
    /// `CreateTime` ties never return an earlier job (CONN-P1-2).
    pub async fn latest_schema_change_job_id(&self, database: &str, table: &str) -> Option<String> {
        let mut conn = self.get_initialized_conn().await.ok()?;
        let sql = format!(
            "SHOW ALTER TABLE COLUMN FROM `{}` WHERE TableName = '{}' ORDER BY CreateTime DESC LIMIT 10",
            database.replace('`', "``"),
            table.replace('\\', "\\\\").replace('\'', "''")
        );
        let rows: Vec<Row> = conn.query(&sql).await.ok()?;
        let jobs: Vec<SchemaChangeJobRow> = rows
            .iter()
            .map(|r| SchemaChangeJobRow {
                job_id: row_str_by_name(r, "JobId"),
                state: row_str_by_name(r, "State"),
                msg: row_str_by_name(r, "Msg"),
            })
            .collect();
        select_latest_schema_change_job(&jobs)
            .map(|j| j.job_id.clone())
            .filter(|id| !id.is_empty())
    }

    pub async fn wait_schema_change_ready(
        &self,
        database: &str,
        table: &str,
        max_wait_secs: u64,
    ) -> Result<()> {
        self.wait_schema_change_ready_since(database, table, max_wait_secs, None)
            .await
    }

    pub async fn wait_schema_change_ready_since(
        &self,
        database: &str,
        table: &str,
        max_wait_secs: u64,
        baseline_job_id: Option<&str>,
    ) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(max_wait_secs);
        let sql = format!(
            "SHOW ALTER TABLE COLUMN FROM `{}` WHERE TableName = '{}' ORDER BY CreateTime DESC LIMIT 10",
            database.replace('`', "``"),
            table.replace('\\', "\\\\").replace('\'', "''")
        );
        let mut consecutive_errors = 0u32;
        loop {
            let rows: Vec<Row> = match conn.query(&sql).await {
                Ok(r) => {
                    consecutive_errors = 0;
                    r
                }
                Err(e) => {
                    consecutive_errors += 1;
                    if consecutive_errors >= 5 || tokio::time::Instant::now() >= deadline {
                        return Err(e).with_context(|| {
                            format!(
                                "SHOW ALTER TABLE COLUMN failed on {}.{}",
                                database, table
                            )
                        });
                    }
                    tokio::time::sleep(Duration::from_millis(800)).await;
                    // Reacquire connection on error so a dropped/broken FE session does not fail 5x in a row
                    if let Ok(fresh_conn) = self.get_initialized_conn().await {
                        conn = fresh_conn;
                    }
                    continue;
                }
            };
            let jobs: Vec<SchemaChangeJobRow> = rows
                .iter()
                .map(|r| SchemaChangeJobRow {
                    job_id: row_str_by_name(r, "JobId"),
                    state: row_str_by_name(r, "State"),
                    msg: row_str_by_name(r, "Msg"),
                })
                .collect();
            if let Some(latest) = select_latest_schema_change_job(&jobs) {
                let job_id = latest.job_id.as_str();
                // Light schema change completes synchronously without creating a new ALTER job row
                if baseline_job_id.is_some_and(|prev| !prev.is_empty() && prev == job_id) {
                    return Ok(());
                }
                let state = latest.state.as_str();
                if state.eq_ignore_ascii_case("FINISHED") || state.is_empty() {
                    return Ok(());
                }
                if state.eq_ignore_ascii_case("CANCELLED") {
                    return Err(anyhow!(
                        "Doris schema change cancelled on {}.{}: {}",
                        database,
                        table,
                        latest.msg
                    ));
                }
                debug!(
                    "Waiting Doris schema change {}.{}: job_id={} state={}",
                    database, table, job_id, state
                );
            } else {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(anyhow!(
                    "Timed out waiting for Doris schema change on {}.{}",
                    database,
                    table
                ));
            }
            tokio::time::sleep(Duration::from_millis(800)).await;
        }
    }

    pub async fn table_exists(&self, database: &str, table: &str) -> Result<bool> {
        let sql = format!(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = {} AND table_name = {}",
            quote_doris_sql_string(database),
            quote_doris_sql_string(table),
        );
        let row = self
            .query_first_row_with_retry(&sql, &format!("table_exists({}.{})", database, table))
            .await?;
        let cnt = row
            .as_ref()
            .and_then(|r| value_to_i128(r.as_ref(0)))
            .unwrap_or(0);
        Ok(cnt > 0)
    }

    pub async fn count_rows(&self, database: &str, table: &str, where_clause: Option<&str>) -> Result<i64> {
        let mut sql = format!(
            "SELECT COUNT(*) FROM `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        if let Some(w) = where_clause.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" WHERE ");
            sql.push_str(w);
        }
        let row = self
            .query_first_row_with_retry(&sql, &format!("count_rows({}.{})", database, table))
            .await?;
        let cnt = row
            .as_ref()
            .and_then(|r| value_to_i128(r.as_ref(0)))
            .and_then(|v| i64::try_from(v).ok())
            .unwrap_or(0);
        Ok(cnt)
    }

    /// Lightweight non-scanning row/byte estimate from Doris `information_schema.tables`.
    pub async fn fetch_table_estimate(&self, database: &str, table: &str) -> Result<(u64, u64)> {
        let sql = format!(
            "SELECT COALESCE(TABLE_ROWS, 0), COALESCE(DATA_LENGTH, 0) \
             FROM information_schema.tables \
             WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
            quote_doris_sql_string(database),
            quote_doris_sql_string(table),
        );
        let row = self
            .query_first_row_with_retry(
                &sql,
                &format!("fetch_table_estimate({}.{})", database, table),
            )
            .await?;
        if let Some(r) = row {
            let rows = value_to_i128(r.as_ref(0)).unwrap_or(0).max(0) as u64;
            let bytes = value_to_i128(r.as_ref(1)).unwrap_or(0).max(0) as u64;
            Ok((rows, bytes))
        } else {
            Ok((0, 0))
        }
    }

    pub async fn introspect_table_schema(&self, database: &str, table: &str) -> Result<TableSchema> {
        let col_sql = format!(
            "SELECT column_name, data_type, column_type, is_nullable, column_default, column_key, column_comment \
             FROM information_schema.columns \
             WHERE table_schema = {} AND table_name = {} \
             ORDER BY ordinal_position",
            quote_doris_sql_string(database),
            quote_doris_sql_string(table),
        );

        let mut columns = Vec::new();
        let mut primary_keys = Vec::new();
        let mut detected_model: Option<String> = None;

        match self
            .query_rows_with_retry(
                &col_sql,
                &format!("introspect_table_schema({}.{})", database, table),
            )
            .await
        {
            Ok(rows) if !rows.is_empty() => {
                columns.reserve(rows.len());
                for (idx, row) in rows.into_iter().enumerate() {
                    let name = row_str(&row, 0);
                    let _dt = row_str(&row, 1);
                    let ct = row_str(&row, 2);
                    let is_null = row_opt_str(&row, 3).unwrap_or_else(|| "YES".into());
                    let cdef = row_opt_str(&row, 4);
                    let ckey = row_str(&row, 5);
                    let cmt = row_opt_str(&row, 6);

                    let mut col = ColumnSchema::from_raw_type(name.clone(), ct);
                    col.nullable = is_null.eq_ignore_ascii_case("YES");
                    col.default_value = cdef;
                    col.comment = cmt;

                    let key_up = ckey.to_ascii_uppercase();
                    if is_doris_key_column_flag(&key_up) {
                        col.is_primary_key = true;
                        col.is_doris_key = true;
                        col.pk_ordinal = Some(idx as u32 + 1);
                        primary_keys.push(name);
                        detected_model = Some("UNIQUE_MOR".to_string());
                    } else if key_up == "DUP" {
                        col.is_doris_key = true;
                        if detected_model.is_none() {
                            detected_model = Some("DUPLICATE".to_string());
                        }
                    } else if key_up == "AGG" {
                        col.is_doris_key = true;
                        if detected_model.is_none() {
                            detected_model = Some("AGGREGATE".to_string());
                        }
                    }
                    columns.push(col);
                }
            }
            info_err_or_empty => {
                // Fallback for Doris FE `MEM_ALLOC_FAILED` on information_schema or StarRocks DESC quirks:
                // Try `SHOW FULL COLUMNS` first, then `DESC`.
                let fq = format!(
                    "`{}`.`{}`",
                    database.replace('`', "``"),
                    table.replace('`', "``")
                );
                let show_sql = format!("SHOW FULL COLUMNS FROM {}", fq);
                let fallback_rows = match self
                    .query_rows_with_retry(&show_sql, &format!("SHOW FULL COLUMNS {}", fq))
                    .await
                {
                    Ok(r) if !r.is_empty() => Ok((r, true)),
                    _ => self
                        .query_rows_with_retry(&format!("DESC {}", fq), &format!("DESC {}", fq))
                        .await
                        .map(|r| (r, false)),
                };
                match fallback_rows {
                    Ok((rows, is_show_full)) if !rows.is_empty() => {
                        columns.reserve(rows.len());
                        for (idx, row) in rows.into_iter().enumerate() {
                            // SHOW FULL COLUMNS: Field(0), Type(1), Collation(2), Null(3), Key(4), Default(5), Extra(6), Privileges(7), Comment(8)
                            // DESC:              Field(0), Type(1), Null(2), Key(3), Default(4), Extra(5)
                            let name = row_str(&row, 0);
                            let ct = row_str(&row, 1);
                            let (is_null, ckey, cdef, cmt) = if is_show_full {
                                (
                                    row_opt_str(&row, 3).unwrap_or_else(|| "YES".into()),
                                    row_str(&row, 4),
                                    row_opt_str(&row, 5),
                                    row_opt_str(&row, 8),
                                )
                            } else {
                                (
                                    row_opt_str(&row, 2).unwrap_or_else(|| "YES".into()),
                                    row_str(&row, 3),
                                    row_opt_str(&row, 4),
                                    None,
                                )
                            };
                            let mut col = ColumnSchema::from_raw_type(name.clone(), ct);
                            col.nullable = is_null.eq_ignore_ascii_case("YES");
                            col.default_value = cdef;
                            col.comment = cmt;
                            let key_up = ckey.to_ascii_uppercase();
                            if is_doris_key_column_flag(&key_up) {
                                col.is_primary_key = true;
                                col.is_doris_key = true;
                                col.pk_ordinal = Some(idx as u32 + 1);
                                primary_keys.push(name);
                                detected_model = Some("UNIQUE_MOR".to_string());
                            } else if key_up == "DUP" {
                                col.is_doris_key = true;
                                if detected_model.is_none() {
                                    detected_model = Some("DUPLICATE".to_string());
                                }
                            } else if key_up == "AGG" {
                                col.is_doris_key = true;
                                if detected_model.is_none() {
                                    detected_model = Some("AGGREGATE".to_string());
                                }
                            }
                            columns.push(col);
                        }
                    }
                    Ok(_) => {
                        if let Err(orig_err) = info_err_or_empty {
                            return Err(orig_err);
                        }
                        return Err(anyhow!(
                            "Doris/StarRocks table {}.{} not found or has no columns",
                            database,
                            table
                        ));
                    }
                    Err(fb_err) => {
                        if let Err(orig_err) = info_err_or_empty {
                            return Err(anyhow!(
                                "Doris/StarRocks introspect failed on {}.{} (information_schema: {}; fallback SHOW FULL COLUMNS/DESC: {})",
                                database,
                                table,
                                orig_err,
                                fb_err
                            ));
                        }
                        return Err(fb_err);
                    }
                }
            }
        }

        let cmt_sql = format!(
            "SELECT table_comment FROM information_schema.tables WHERE table_schema = {} AND table_name = {}",
            quote_doris_sql_string(database),
            quote_doris_sql_string(table),
        );
        let tbl_comment: Option<String> = self
            .query_first_row_with_retry(
                &cmt_sql,
                &format!("fetch table_comment({}.{})", database, table),
            )
            .await
            .ok()
            .flatten()
            .and_then(|r| row_opt_str(&r, 0))
            .filter(|s| !s.is_empty());

        // Confirm table model and MoW vs MoR via SHOW CREATE TABLE when possible
        let create_sql = format!(
            "SHOW CREATE TABLE `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        let mut conn = self.get_initialized_conn().await?;
        match conn.query_first::<Row, _>(create_sql).await {
            Ok(Some(row)) => {
                if let Some(ddl) = row_opt_str(&row, 1) {
                    apply_detected_doris_model(
                        &mut detected_model,
                        &mut primary_keys,
                        &mut columns,
                        &ddl,
                    );
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!(
                    "SHOW CREATE TABLE {}.{} failed (keeping conservative model {:?}): {}",
                    database, table, detected_model, e
                );
            }
        }

        Ok(TableSchema {
            database: database.to_string(),
            table: table.to_string(),
            columns,
            primary_keys,
            unique_keys: vec![],
            comment: tbl_comment,
            table_model: detected_model,
        })
    }

    pub async fn list_table_indexes(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Vec<rustcdc_schema::TableIndexMeta>> {
        let sql = format!(
            "SHOW INDEX FROM `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        let rows = self
            .query_rows_with_retry(&sql, &format!("SHOW INDEX {}.{}", database, table))
            .await
            .unwrap_or_default();
        let mut map: std::collections::BTreeMap<String, (bool, Vec<String>)> =
            std::collections::BTreeMap::new();
        for row in rows {
            // SHOW INDEX: Table(0), Non_unique(1), Key_name(2), Seq_in_index(3), Column_name(4)
            let non_unique = row_str(&row, 1) != "0";
            let key_name = row_str(&row, 2);
            let col_name = row_str(&row, 4);
            if key_name.is_empty() || key_name.eq_ignore_ascii_case("PRIMARY") || col_name.is_empty() {
                continue;
            }
            let entry = map
                .entry(key_name)
                .or_insert_with(|| (!non_unique, Vec::new()));
            entry.1.push(col_name);
        }
        Ok(map
            .into_iter()
            .map(|(name, (unique, columns))| rustcdc_schema::TableIndexMeta {
                name,
                columns,
                unique,
                primary: false,
            })
            .collect())
    }

    /// Batch-introspects all existing Doris tables & columns across `databases` in just 2 SQL queries
    /// (`information_schema.columns` + `information_schema.tables`) so cold-start restarts of 100+
    /// tables avoid hundreds of serial FE metadata round-trips.
    pub async fn fetch_existing_tables_and_columns_batch(
        &self,
        databases: &[String],
    ) -> Result<HashMap<(String, String), TableSchema>> {
        let mut unique_dbs: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for db in databases {
            let t = db.trim();
            if !t.is_empty() && seen.insert(t.to_ascii_lowercase()) {
                unique_dbs.push(t.to_string());
            }
        }
        if unique_dbs.is_empty() {
            return Ok(HashMap::new());
        }

        let mut out: HashMap<(String, String), TableSchema> = HashMap::new();
        let mut comments: HashMap<(String, String), String> = HashMap::new();
        let mut ambiguous_key_tables: HashSet<(String, String)> = HashSet::new();

        for chunk in unique_dbs.chunks(32) {
            let in_list = chunk
                .iter()
                .map(|d| quote_doris_sql_string(d))
                .collect::<Vec<_>>()
                .join(", ");

            let tbl_sql = format!(
                "SELECT table_schema, table_name, table_comment \
                 FROM information_schema.tables \
                 WHERE table_schema IN ({})",
                in_list
            );
            if let Ok(trows) = self
                .query_rows_with_retry(&tbl_sql, "batch fetch information_schema.tables")
                .await
            {
                for r in trows {
                    let db = row_str(&r, 0);
                    let tbl = row_str(&r, 1);
                    if let Some(cmt) = row_opt_str(&r, 2).filter(|s| !s.is_empty()) {
                        comments.insert((db.to_ascii_lowercase(), tbl.to_ascii_lowercase()), cmt);
                    }
                }
            }

            let col_sql = format!(
                "SELECT table_schema, table_name, column_name, data_type, column_type, \
                        is_nullable, column_default, column_key, column_comment \
                 FROM information_schema.columns \
                 WHERE table_schema IN ({}) \
                 ORDER BY table_schema, table_name, ordinal_position",
                in_list
            );
            let rows = self
                .query_rows_with_retry(&col_sql, "batch fetch information_schema.columns")
                .await?;

            for row in rows {
                let db = row_str(&row, 0);
                let tbl = row_str(&row, 1);
                let name = row_str(&row, 2);
                let _dt = row_str(&row, 3);
                let ct = row_str(&row, 4);
                let is_null = row_opt_str(&row, 5).unwrap_or_else(|| "YES".into());
                let cdef = row_opt_str(&row, 6);
                let ckey = row_str(&row, 7);
                let cmt = row_opt_str(&row, 8);

                let key = (db.to_ascii_lowercase(), tbl.to_ascii_lowercase());
                let entry = out.entry(key.clone()).or_insert_with(|| TableSchema {
                    database: db.clone(),
                    table: tbl.clone(),
                    columns: Vec::new(),
                    primary_keys: Vec::new(),
                    unique_keys: Vec::new(),
                    comment: comments.get(&key).cloned(),
                    table_model: None,
                });

                let idx = entry.columns.len();
                let mut col = ColumnSchema::from_raw_type(name.clone(), ct);
                col.nullable = is_null.eq_ignore_ascii_case("YES");
                col.default_value = cdef;
                col.comment = cmt;

                let key_up = ckey.to_ascii_uppercase();
                if is_doris_key_column_flag(&key_up) {
                    col.is_primary_key = true;
                    col.is_doris_key = true;
                    col.pk_ordinal = Some(idx as u32 + 1);
                    entry.primary_keys.push(name);
                    entry.table_model = Some("UNIQUE_MOR".to_string());
                    if matches!(key_up.as_str(), "YES" | "TRUE") {
                        ambiguous_key_tables.insert(key.clone());
                    }
                } else if key_up == "DUP" {
                    col.is_doris_key = true;
                    if entry.table_model.is_none() {
                        entry.table_model = Some("DUPLICATE".to_string());
                    }
                } else if key_up == "AGG" {
                    col.is_doris_key = true;
                    if entry.table_model.is_none() {
                        entry.table_model = Some("AGGREGATE".to_string());
                    }
                }
                entry.columns.push(col);
            }
        }

        // Doris 2.x/3.x reports `COLUMN_KEY = YES/TRUE` for DUPLICATE/AGGREGATE sort keys as well as
        // UNIQUE keys; confirm authoritative table model via `SHOW CREATE TABLE` so non-UNIQUE tables
        // never get falsely classified as `UNIQUE_MOR` with bogus primary keys / `__DORIS_DELETE_SIGN__`.
        if !ambiguous_key_tables.is_empty() {
            if let Ok(mut conn) = self.get_initialized_conn().await {
                for key in ambiguous_key_tables {
                    if let Some(schema) = out.get_mut(&key) {
                        let create_sql = format!(
                            "SHOW CREATE TABLE `{}`.`{}`",
                            schema.database.replace('`', "``"),
                            schema.table.replace('`', "``")
                        );
                        if let Ok(Some(row)) = conn.query_first::<Row, _>(create_sql).await {
                            if let Some(ddl) = row_opt_str(&row, 1) {
                                apply_detected_doris_model(
                                    &mut schema.table_model,
                                    &mut schema.primary_keys,
                                    &mut schema.columns,
                                    &ddl,
                                );
                            }
                        }
                    }
                }
            }
        }

        Ok(out)
    }

    /// Refines `table_model`, `primary_keys`, and column PK flags via `SHOW CREATE TABLE`.
    pub async fn confirm_table_schema(&self, schema: &mut TableSchema) {
        let Ok(mut conn) = self.get_initialized_conn().await else {
            return;
        };
        let create_sql = format!(
            "SHOW CREATE TABLE `{}`.`{}`",
            schema.database.replace('`', "``"),
            schema.table.replace('`', "``")
        );
        if let Ok(Some(row)) = conn.query_first::<Row, _>(create_sql).await {
            if let Some(ddl) = row_opt_str(&row, 1) {
                apply_detected_doris_model(
                    &mut schema.table_model,
                    &mut schema.primary_keys,
                    &mut schema.columns,
                    &ddl,
                );
            }
        }
    }

    /// Refines `table_model` (e.g. confirming `UNIQUE_MOW` vs `UNIQUE_MOR`) via `SHOW CREATE TABLE`.
    pub async fn confirm_table_model(
        &self,
        database: &str,
        table: &str,
        fallback: Option<String>,
    ) -> Option<String> {
        let mut conn = match self.get_initialized_conn().await {
            Ok(c) => c,
            Err(_) => return fallback,
        };
        let create_sql = format!(
            "SHOW CREATE TABLE `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        match conn.query_first::<Row, _>(create_sql).await {
            Ok(Some(row)) => row_opt_str(&row, 1)
                .and_then(|ddl| detect_doris_model_from_create_ddl(&ddl).map(str::to_string))
                .or(fallback),
            _ => fallback,
        }
    }

    /// Plans range-split chunks on a numeric `split_pk` column for concurrent Doris reads.
    /// Guards against `i128::MAX` overflow, checks numeric column type, uses closed `<= hi` on the
    /// tail chunk, and adds an `IS NULL` chunk when `split_pk` is nullable.
    pub async fn plan_chunks(
        &self,
        database: &str,
        table: &str,
        split_pk: Option<&str>,
        where_clause: Option<&str>,
        concurrency: u32,
    ) -> Result<Vec<ChunkRange>> {
        let base_where = where_clause
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let Some(pk) = split_pk.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(vec![ChunkRange {
                chunk_id: 0,
                where_clause: base_where,
            }]);
        };
        if concurrency <= 1 {
            return Ok(vec![ChunkRange {
                chunk_id: 0,
                where_clause: base_where,
            }]);
        }

        // Verify split_pk column is an integer/largeint type and check nullability
        let col_meta_sql = format!(
            "SELECT data_type, is_nullable FROM information_schema.columns \
             WHERE table_schema = {} AND table_name = {} AND column_name = {}",
            quote_doris_sql_string(database),
            quote_doris_sql_string(table),
            quote_doris_sql_string(pk),
        );
        let col_meta: Option<Row> = self
            .query_first_row_with_retry(
                &col_meta_sql,
                &format!("plan_chunks column meta({}.{}.{})", database, table, pk),
            )
            .await
            .ok()
            .flatten();
        let (split_kind, pk_nullable) = if let Some(r) = col_meta {
            let dt = row_str(&r, 0).to_ascii_lowercase();
            let nullable = row_str(&r, 1).eq_ignore_ascii_case("YES");
            let kind = match dt.as_str() {
                "tinyint" | "smallint" | "int" | "integer" | "bigint" | "largeint" => "numeric",
                "varchar" | "char" | "string" => "string",
                "date" | "datev2" | "datetime" | "datetimev2" => "temporal",
                _ => "other",
            };
            (kind, nullable)
        } else {
            ("other", true)
        };
        if split_kind == "other" {
            return Ok(vec![ChunkRange {
                chunk_id: 0,
                where_clause: base_where,
            }]);
        }

        let pk_esc = pk.replace('`', "``");
        let mut mm_sql = if split_kind == "numeric" {
            format!(
                "SELECT MIN(`{pk}`), MAX(`{pk}`) FROM `{db}`.`{tbl}`",
                pk = pk_esc,
                db = database.replace('`', "``"),
                tbl = table.replace('`', "``"),
            )
        } else {
            format!(
                "SELECT CAST(MIN(`{pk}`) AS STRING), CAST(MAX(`{pk}`) AS STRING) FROM `{db}`.`{tbl}`",
                pk = pk_esc,
                db = database.replace('`', "``"),
                tbl = table.replace('`', "``"),
            )
        };
        if let Some(w) = &base_where {
            mm_sql.push_str(" WHERE ");
            mm_sql.push_str(w);
        }
        let row: Option<Row> = self
            .query_first_row_with_retry(
                &mm_sql,
                &format!("plan_chunks min/max({}.{})", database, table),
            )
            .await?;
        let Some(row) = row else {
            return Ok(vec![]);
        };

        if split_kind != "numeric" {
            let min_s = row_opt_str(&row, 0).filter(|s| !s.is_empty());
            let max_s = row_opt_str(&row, 1).filter(|s| !s.is_empty());
            if let (Some(lo), Some(hi)) = (min_s, max_s) {
                let ranges_res = if split_kind == "temporal" {
                    rustcdc_connector_api::split_util::split_timestamp_range(
                        &lo,
                        &hi,
                        concurrency.clamp(1, 256) as usize,
                    )
                } else {
                    rustcdc_connector_api::split_util::split_ascii_string_range(
                        &lo,
                        &hi,
                        concurrency.clamp(1, 256) as usize,
                    )
                };
                if let Ok(ranges) = ranges_res {
                    if ranges.len() > 1 {
                        let mut chunks: Vec<ChunkRange> = ranges
                            .into_iter()
                            .enumerate()
                            .map(|(idx, (r_lo, r_hi, is_last))| {
                                let op = if is_last { "<=" } else { "<" };
                                let pred = format!(
                                    "`{pk}` >= {lo} AND `{pk}` {op} {hi}",
                                    pk = pk_esc,
                                    lo = quote_doris_sql_string(&r_lo),
                                    op = op,
                                    hi = quote_doris_sql_string(&r_hi),
                                );
                                let combined = match &base_where {
                                    Some(w) => format!("({}) AND ({})", w, pred),
                                    None => pred,
                                };
                                ChunkRange {
                                    chunk_id: idx as u64,
                                    where_clause: Some(combined),
                                }
                            })
                            .collect();
                        if pk_nullable {
                            let null_expr = format!("`{}` IS NULL", pk_esc);
                            let combined = match &base_where {
                                Some(w) => format!("({}) AND {}", w, null_expr),
                                None => null_expr,
                            };
                            chunks.push(ChunkRange {
                                chunk_id: chunks.len() as u64,
                                where_clause: Some(combined),
                            });
                        }
                        info!(
                            "Planned {} {} split chunks on Doris {}.{} split_pk={} ['{}'..='{}']",
                            chunks.len(),
                            split_kind,
                            database,
                            table,
                            pk,
                            lo,
                            hi
                        );
                        return Ok(chunks);
                    }
                }
            }
            return Ok(vec![ChunkRange {
                chunk_id: 0,
                where_clause: base_where,
            }]);
        }

        let min_v = value_to_i128(row.as_ref(0));
        let max_v = value_to_i128(row.as_ref(1));

        match (min_v, max_v) {
            (Some(lo), Some(hi)) if hi > lo => {
                let mut chunks = build_doris_numeric_chunks(pk, lo, hi, concurrency, &base_where);
                if pk_nullable {
                    let null_expr = format!("`{}` IS NULL", pk_esc);
                    let combined = match &base_where {
                        Some(w) => format!("({}) AND {}", w, null_expr),
                        None => null_expr,
                    };
                    chunks.push(ChunkRange {
                        chunk_id: chunks.len() as u64,
                        where_clause: Some(combined),
                    });
                }
                info!(
                    "Planned {} numeric split chunks on Doris {}.{} split_pk={} [{}..={}]",
                    chunks.len(),
                    database,
                    table,
                    pk,
                    lo,
                    hi
                );
                Ok(chunks)
            }
            _ => Ok(vec![ChunkRange {
                chunk_id: 0,
                where_clause: base_where,
            }]),
        }
    }

    pub async fn read_rows_in_batches<F, Fut>(
        &self,
        database: &str,
        table: &str,
        columns: &[String],
        where_clause: Option<&str>,
        batch_size: usize,
        mut on_batch: F,
    ) -> Result<u64>
    where
        F: FnMut(Vec<RowRecord>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let mut conn = self.get_initialized_conn().await?;
        let _ = conn
            .query_drop(format!("SET query_timeout = {}", self.query_timeout_secs))
            .await;

        let col_list = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| format!("`{}`", c.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut sql = format!(
            "SELECT {} FROM `{}`.`{}`",
            col_list,
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        if let Some(w) = where_clause.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" WHERE ");
            sql.push_str(w);
        }

        const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
        let mut total = 0u64;
        let mut batch_bytes = 0usize;
        let mut buf: Vec<RowRecord> = Vec::with_capacity(batch_size.clamp(1, 50_000));
        let mut stream = conn.query_iter(&sql).await?;
        let stream_cols: Vec<Column> = stream
            .columns()
            .as_ref()
            .map(|cs| cs.to_vec())
            .unwrap_or_default();
        let col_names: Vec<String> = if !stream_cols.is_empty() {
            stream_cols
                .iter()
                .map(|c| c.name_str().to_string())
                .collect()
        } else {
            columns.to_vec()
        };

        while let Some(row) = stream.next().await? {
            let mut vals = Vec::with_capacity(col_names.len());
            let mut row_bytes = col_names.len() * 12;
            for idx in 0..col_names.len() {
                let cell = mysql_value_to_cell_typed(row.as_ref(idx), stream_cols.get(idx));
                row_bytes += match &cell {
                    CellValue::String(s) | CellValue::Decimal(s) => s.len() + 4,
                    CellValue::Bytes(b) => b.len() * 2 + 4,
                    CellValue::Json(j) => j.to_string().len() + 4,
                    _ => 12,
                };
                vals.push(cell);
            }
            buf.push(RowRecord {
                columns: col_names.clone(),
                values: vals,
            });
            total += 1;
            batch_bytes += row_bytes;
            if buf.len() >= batch_size.max(1) || batch_bytes >= MAX_BATCH_BYTES {
                let batch = std::mem::replace(&mut buf, Vec::with_capacity(batch_size.clamp(1, 50_000)));
                batch_bytes = 0;
                on_batch(batch).await?;
            }
        }
        drop(stream);
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }

    pub async fn max_watermark(&self, database: &str, table: &str, watermark_col: &str) -> Result<Option<String>> {
        let sql = format!(
            "SELECT CAST(MAX(`{}`) AS STRING) FROM `{}`.`{}`",
            watermark_col.replace('`', "``"),
            database.replace('`', "``"),
            table.replace('`', "``"),
        );
        let row = self
            .query_first_row_with_retry(
                &sql,
                &format!("max_watermark({}.{}.{})", database, table, watermark_col),
            )
            .await?;
        Ok(row.and_then(|r| mysql_value_to_cell(r.as_ref(0)).to_display_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SchemaChangeJobRow {
    pub job_id: String,
    pub state: String,
    pub msg: String,
}

/// Selects the newest Doris `SHOW ALTER TABLE COLUMN` job by maximum numeric `JobId` so
/// 1-second `CreateTime` ties never return an earlier finished job (CONN-P1-2).
pub(crate) fn select_latest_schema_change_job(
    jobs: &[SchemaChangeJobRow],
) -> Option<&SchemaChangeJobRow> {
    jobs.iter().max_by(|a, b| {
        let a_id = a.job_id.trim();
        let b_id = b.job_id.trim();
        match (a_id.parse::<u64>(), b_id.parse::<u64>()) {
            (Ok(na), Ok(nb)) => na.cmp(&nb),
            (Ok(_), Err(_)) => std::cmp::Ordering::Greater,
            (Err(_), Ok(_)) => std::cmp::Ordering::Less,
            (Err(_), Err(_)) => a_id.cmp(b_id),
        }
    })
}

/// Classification of a Doris watermark column for incremental WHERE predicate formatting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DorisWatermarkKind {
    Date,
    DateTime,
    Numeric,
    Other,
}

fn is_strict_sql_number(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() {
        return false;
    }
    let body = t
        .strip_prefix('-')
        .or_else(|| t.strip_prefix('+'))
        .unwrap_or(t);
    if body.is_empty() {
        return false;
    }
    let mut parts = body.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some() {
        return false;
    }
    let int_ok = !int_part.is_empty() && int_part.bytes().all(|b| b.is_ascii_digit());
    let frac_ok = frac_part.is_none_or(|f| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()));
    int_ok && frac_ok
}

fn format_doris_watermark_literal(val: &str, kind: DorisWatermarkKind) -> String {
    if kind == DorisWatermarkKind::Numeric && is_strict_sql_number(val) {
        val.trim().to_string()
    } else {
        quote_doris_sql_string(val)
    }
}

/// Strictly validates an ISO-8601 `YYYY-MM-DD` date string (never matches negative integers like
/// `"-5"` or hyphenated UUIDs).
pub fn is_strict_iso_date(s: &str) -> bool {
    let b = s.trim().as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let digits_ok = b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit);
    if !digits_ok {
        return false;
    }
    let mon: u32 = ((b[5] - b'0') as u32) * 10 + ((b[6] - b'0') as u32);
    let day: u32 = ((b[8] - b'0') as u32) * 10 + ((b[9] - b'0') as u32);
    (1..=12).contains(&mon) && (1..=31).contains(&day)
}

/// Strictly validates an ISO-8601 `YYYY-MM-DD HH:MM:SS[.ffffff]` (or `T`-separated) datetime string.
pub fn is_strict_iso_datetime(s: &str) -> bool {
    let t = s.trim();
    if t.len() < 19 {
        return false;
    }
    let b = t.as_bytes();
    if !is_strict_iso_date(&t[0..10]) || !matches!(b[10], b' ' | b'T') {
        return false;
    }
    if b[13] != b':' || b[16] != b':' {
        return false;
    }
    let digits_ok = b[11..13].iter().all(u8::is_ascii_digit)
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[17..19].iter().all(u8::is_ascii_digit);
    if !digits_ok {
        return false;
    }
    let hh: u32 = ((b[11] - b'0') as u32) * 10 + ((b[12] - b'0') as u32);
    let mm: u32 = ((b[14] - b'0') as u32) * 10 + ((b[15] - b'0') as u32);
    let ss: u32 = ((b[17] - b'0') as u32) * 10 + ((b[18] - b'0') as u32);
    if hh > 23 || mm > 59 || ss > 59 {
        return false;
    }
    if t.len() == 19 {
        return true;
    }
    b[19] == b'.' && t.len() > 20 && b[20..].iter().all(u8::is_ascii_digit)
}

/// Determines watermark column temporal kind from explicit `col_data_type` when available,
/// falling back to strict `YYYY-MM-DD` / `YYYY-MM-DD HH:MM:SS` parsing (never `contains('-')`).
pub fn classify_doris_watermark_kind(
    value: &str,
    col_data_type: Option<&str>,
) -> DorisWatermarkKind {
    if let Some(dt) = col_data_type.map(str::trim).filter(|s| !s.is_empty()) {
        let base = dt
            .split(|c: char| c == '(' || c.is_ascii_whitespace())
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        return match base.as_str() {
            "date" | "datev2" => DorisWatermarkKind::Date,
            "datetime" | "datetimev2" | "timestamp" => DorisWatermarkKind::DateTime,
            "tinyint" | "smallint" | "int" | "integer" | "bigint" | "largeint" | "decimal"
            | "decimalv2" | "decimalv3" | "numeric" | "float" | "double" => {
                DorisWatermarkKind::Numeric
            }
            _ => DorisWatermarkKind::Other,
        };
    }
    if is_strict_iso_datetime(value) {
        DorisWatermarkKind::DateTime
    } else if is_strict_iso_date(value) {
        DorisWatermarkKind::Date
    } else {
        DorisWatermarkKind::Other
    }
}

/// Formats a Doris incremental watermark polling WHERE predicate driven by column `data_type`
/// (or strict ISO date/datetime parsing when schema is absent) so negative integers (`-5`) and
/// hyphenated UUIDs are never misclassified as `DATE` (CONN-P1-2).
pub fn format_doris_watermark_where(
    col: &str,
    prev_wm: Option<&str>,
    upper_wm: Option<&str>,
    cutoff: Option<&str>,
    lookback_secs: u64,
    extra_filter: Option<&str>,
    col_data_type: Option<&str>,
) -> Option<String> {
    let esc_col = col.replace('`', "``");
    let mut parts: Vec<String> = Vec::new();
    if let Some(prev) = prev_wm {
        let kind = classify_doris_watermark_kind(prev, col_data_type);
        match kind {
            DorisWatermarkKind::DateTime if lookback_secs > 0 => {
                let base = format!(
                    "`{}` >= DATE_SUB({}, INTERVAL {} SECOND)",
                    esc_col,
                    quote_doris_sql_string(prev),
                    lookback_secs
                );
                if let Some(c) = cutoff {
                    parts.push(format!(
                        "({}) AND `{}` > {}",
                        base,
                        esc_col,
                        quote_doris_sql_string(c)
                    ));
                } else {
                    parts.push(base);
                }
            }
            DorisWatermarkKind::Date => {
                if cutoff.is_some_and(|c| c == prev) {
                    parts.push(format!("`{}` > {}", esc_col, quote_doris_sql_string(prev)));
                } else {
                    parts.push(format!("`{}` >= {}", esc_col, quote_doris_sql_string(prev)));
                }
            }
            DorisWatermarkKind::Numeric | DorisWatermarkKind::DateTime | DorisWatermarkKind::Other => {
                parts.push(format!(
                    "`{}` > {}",
                    esc_col,
                    format_doris_watermark_literal(prev, kind)
                ));
            }
        }
    }
    if let Some(upper) = upper_wm {
        let upper_kind = classify_doris_watermark_kind(upper, col_data_type);
        parts.push(format!(
            "`{}` <= {}",
            esc_col,
            format_doris_watermark_literal(upper, upper_kind)
        ));
    }
    if let Some(ef) = extra_filter.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(format!("({})", ef));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" AND "))
    }
}

/// Pure chunk range builder (overflow-safe across full `i128` range including `i128::MAX`).
pub(crate) fn build_doris_numeric_chunks(
    pk: &str,
    lo: i128,
    hi: i128,
    concurrency: u32,
    base_where: &Option<String>,
) -> Vec<ChunkRange> {
    let parts = (concurrency as u128).max(1);
    let span = hi.abs_diff(lo);
    let step_u = (span / parts).max(1);
    let step = i128::try_from(step_u).unwrap_or(i128::MAX);
    let pk_esc = pk.replace('`', "``");

    let mut chunks = Vec::new();
    let mut cur = lo;
    let mut idx = 0u64;
    while cur <= hi {
        let is_last = (idx as u128 + 1 >= parts) || (cur.saturating_add(step) > hi) || (cur.saturating_add(step) <= cur);
        let range_expr = if is_last {
            format!("(`{}` >= {} AND `{}` <= {})", pk_esc, cur, pk_esc, hi)
        } else {
            let next = cur.saturating_add(step);
            format!("(`{}` >= {} AND `{}` < {})", pk_esc, cur, pk_esc, next)
        };
        let combined = match base_where {
            Some(w) => format!("({}) AND {}", w, range_expr),
            None => range_expr,
        };
        chunks.push(ChunkRange {
            chunk_id: idx,
            where_clause: Some(combined),
        });
        idx += 1;
        if is_last {
            break;
        }
        let next = cur.saturating_add(step);
        if next <= cur {
            break;
        }
        cur = next;
    }
    chunks
}

fn row_opt_str(row: &Row, idx: usize) -> Option<String> {
    match row.as_ref(idx)? {
        Value::NULL => None,
        Value::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Value::Int(i) => Some(i.to_string()),
        Value::UInt(u) => Some(u.to_string()),
        Value::Float(f) => Some(f.to_string()),
        Value::Double(d) => Some(d.to_string()),
        other => Some(format!("{:?}", other)),
    }
}

fn row_str(row: &Row, idx: usize) -> String {
    row_opt_str(row, idx).unwrap_or_default()
}

fn row_str_by_name(row: &Row, col_name: &str) -> String {
    let idx = row
        .columns_ref()
        .iter()
        .position(|c| c.name_str().eq_ignore_ascii_case(col_name));
    idx.map(|i| row_str(row, i)).unwrap_or_default()
}

fn value_to_i128(v: Option<&Value>) -> Option<i128> {
    match v? {
        Value::Int(i) => Some(*i as i128),
        Value::UInt(u) => Some(*u as i128),
        Value::Bytes(b) => std::str::from_utf8(b).ok()?.trim().parse::<i128>().ok(),
        _ => None,
    }
}

pub(crate) fn is_doris_key_column_flag(key_up: &str) -> bool {
    matches!(key_up, "UNI" | "PRI" | "YES" | "TRUE")
}

fn contains_sql_clause_with_paren(normalized_lower: &str, clause: &str) -> bool {
    let mut rest = normalized_lower;
    while let Some(idx) = rest.find(clause) {
        let after = &rest[idx + clause.len()..];
        if after.trim_start().starts_with('(') {
            return true;
        }
        rest = after;
    }
    false
}

/// Strips SQL line/block comments and optionally single-quoted string literals so table-model
/// detection cannot be fooled by keywords appearing inside `COMMENT '...'` or `/* ... */`.
fn strip_ddl_comments_and_strings(ddl: &str, strip_single_quoted: bool) -> String {
    let bytes = ddl.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;
    while i < len {
        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push(' ');
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            out.push(' ');
            continue;
        }
        if strip_single_quoted && bytes[i] == b'\'' {
            i += 1;
            while i < len {
                if bytes[i] == b'\\' && i + 1 < len {
                    i += 2;
                } else if bytes[i] == b'\'' {
                    i += 1;
                    if i < len && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        let ch = ddl[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Classifies Doris / StarRocks table model from `SHOW CREATE TABLE` output.
/// - StarRocks `PRIMARY KEY (...)` -> `"UNIQUE"` (supports delete + partial updates like Doris MoW).
/// - Doris `UNIQUE KEY (...)` -> `"UNIQUE"` only when `enable_unique_key_merge_on_write` is
///   explicitly `"true"`, and `"UNIQUE_MOR"` otherwise (preventing invalid `partial_columns` writes).
/// - `DUPLICATE KEY (...)` -> `"DUPLICATE"`, `AGGREGATE KEY (...)` -> `"AGGREGATE"`.
pub(crate) fn detect_doris_model_from_create_ddl(ddl: &str) -> Option<&'static str> {
    let no_comments_or_strings = strip_ddl_comments_and_strings(ddl, true);
    let normalized: String = no_comments_or_strings
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if contains_sql_clause_with_paren(&normalized, "primary key") {
        Some("UNIQUE")
    } else if contains_sql_clause_with_paren(&normalized, "unique key") {
        let no_comments = strip_ddl_comments_and_strings(ddl, false).to_ascii_lowercase();
        let is_mow = no_comments
            .split("enable_unique_key_merge_on_write")
            .nth(1)
            .and_then(|rest| rest.split(&[',', ')'][..]).next())
            .map(|val| val.contains("true"))
            .unwrap_or(false);
        if is_mow {
            Some("UNIQUE")
        } else {
            Some("UNIQUE_MOR")
        }
    } else if contains_sql_clause_with_paren(&normalized, "duplicate key") {
        Some("DUPLICATE")
    } else if contains_sql_clause_with_paren(&normalized, "aggregate key") {
        Some("AGGREGATE")
    } else {
        None
    }
}

/// Applies authoritative `SHOW CREATE TABLE` table-model detection onto tentatively introspected
/// schema state. When `DUPLICATE` or `AGGREGATE` is confirmed, clears tentative `primary_keys` and
/// column primary-key flags previously populated from `Key = YES/TRUE` sort/group key metadata.
pub(crate) fn apply_detected_doris_model(
    detected_model: &mut Option<String>,
    primary_keys: &mut Vec<String>,
    columns: &mut [ColumnSchema],
    create_ddl: &str,
) {
    if let Some(m) = detect_doris_model_from_create_ddl(create_ddl) {
        *detected_model = Some(m.to_string());
        if matches!(m, "DUPLICATE" | "AGGREGATE") {
            primary_keys.clear();
            for col in columns.iter_mut() {
                col.is_primary_key = false;
                col.pk_ordinal = None;
            }
        }
    }
}

pub fn mysql_value_to_cell(v: Option<&Value>) -> CellValue {
    mysql_value_to_cell_typed(v, None)
}

pub(crate) fn mysql_bytes_to_cell_by_meta(
    b: &[u8],
    col_type: Option<ColumnType>,
    is_unsigned: bool,
    is_binary_charset: bool,
) -> CellValue {
    if let Some(ct) = col_type {
        match ct {
            ColumnType::MYSQL_TYPE_TINY
            | ColumnType::MYSQL_TYPE_SHORT
            | ColumnType::MYSQL_TYPE_INT24
            | ColumnType::MYSQL_TYPE_LONG
            | ColumnType::MYSQL_TYPE_LONGLONG
            | ColumnType::MYSQL_TYPE_YEAR => {
                if let Ok(s) = std::str::from_utf8(b) {
                    let t = s.trim();
                    if is_unsigned {
                        if let Ok(u) = t.parse::<u64>() {
                            return CellValue::UInt(u);
                        }
                    } else if let Ok(i) = t.parse::<i64>() {
                        return CellValue::Int(i);
                    } else if let Ok(u) = t.parse::<u64>() {
                        return CellValue::UInt(u);
                    }
                }
            }
            ColumnType::MYSQL_TYPE_FLOAT | ColumnType::MYSQL_TYPE_DOUBLE => {
                if let Ok(s) = std::str::from_utf8(b) {
                    if let Ok(f) = s.trim().parse::<f64>() {
                        return CellValue::Float(f);
                    }
                }
            }
            ColumnType::MYSQL_TYPE_DECIMAL | ColumnType::MYSQL_TYPE_NEWDECIMAL => {
                if let Ok(s) = std::str::from_utf8(b) {
                    return CellValue::Decimal(s.to_string());
                }
            }
            ColumnType::MYSQL_TYPE_JSON => {
                if let Ok(s) = std::str::from_utf8(b) {
                    if let Ok(jv) = serde_json::from_str::<serde_json::Value>(s) {
                        return CellValue::Json(jv);
                    }
                }
            }
            ColumnType::MYSQL_TYPE_GEOMETRY
            | ColumnType::MYSQL_TYPE_BIT
            | ColumnType::MYSQL_TYPE_TINY_BLOB
            | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
            | ColumnType::MYSQL_TYPE_LONG_BLOB
            | ColumnType::MYSQL_TYPE_BLOB
            | ColumnType::MYSQL_TYPE_STRING
            | ColumnType::MYSQL_TYPE_VAR_STRING
                if is_binary_charset =>
            {
                return CellValue::Bytes(b.to_vec());
            }
            _ => {}
        }
    }
    match std::str::from_utf8(b) {
        Ok(s) => CellValue::String(s.to_string()),
        Err(_) => CellValue::Bytes(b.to_vec()),
    }
}

pub fn mysql_value_to_cell_typed(v: Option<&Value>, col: Option<&Column>) -> CellValue {
    let col_type = col.map(|c| c.column_type());
    let is_unsigned = col.is_some_and(|c| c.flags().contains(ColumnFlags::UNSIGNED_FLAG));
    let is_binary_charset = col.is_some_and(|c| c.character_set() == 63);
    match v {
        None | Some(Value::NULL) => CellValue::Null,
        Some(Value::Int(i)) => CellValue::Int(*i),
        Some(Value::UInt(u)) => CellValue::UInt(*u),
        Some(Value::Float(f)) => CellValue::Float(*f as f64),
        Some(Value::Double(d)) => CellValue::Float(*d),
        Some(Value::Bytes(b)) => {
            mysql_bytes_to_cell_by_meta(b, col_type, is_unsigned, is_binary_charset)
        }
        Some(Value::Date(y, m, d, hh, mm, ss, us)) => {
            let is_date_only = matches!(
                col_type,
                Some(ColumnType::MYSQL_TYPE_DATE | ColumnType::MYSQL_TYPE_NEWDATE)
            );
            let is_datetime_col = matches!(
                col_type,
                Some(
                    ColumnType::MYSQL_TYPE_DATETIME
                        | ColumnType::MYSQL_TYPE_DATETIME2
                        | ColumnType::MYSQL_TYPE_TIMESTAMP
                        | ColumnType::MYSQL_TYPE_TIMESTAMP2
                )
            );
            if is_date_only || (!is_datetime_col && *hh == 0 && *mm == 0 && *ss == 0 && *us == 0) {
                CellValue::String(format!("{:04}-{:02}-{:02}", y, m, d))
            } else if *us == 0 {
                CellValue::String(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    y, m, d, hh, mm, ss
                ))
            } else {
                CellValue::String(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                    y, m, d, hh, mm, ss, us
                ))
            }
        }
        Some(Value::Time(neg, days, hh, mm, ss, us)) => {
            let total_h = (*days as u64) * 24 + (*hh as u64);
            let sign = if *neg { "-" } else { "" };
            if *us == 0 {
                CellValue::String(format!("{}{:02}:{:02}:{:02}", sign, total_h, mm, ss))
            } else {
                CellValue::String(format!(
                    "{}{:02}:{:02}:{:02}.{:06}",
                    sign, total_h, mm, ss, us
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doris_numeric_chunks_handles_i128_max_without_overflow() {
        let chunks = build_doris_numeric_chunks("id", i128::MAX - 10, i128::MAX, 4, &None);
        assert!(!chunks.is_empty());
        assert!(chunks
            .last()
            .unwrap()
            .where_clause
            .as_deref()
            .unwrap()
            .contains(&format!("<= {}", i128::MAX)));
    }

    #[test]
    fn doris_model_detection_treats_legacy_unique_without_mow_property_as_mor() {
        let legacy_mor = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP UNIQUE KEY(`id`) PROPERTIES (\"replication_num\" = \"1\")";
        assert_eq!(detect_doris_model_from_create_ddl(legacy_mor), Some("UNIQUE_MOR"));

        let explicit_mor = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP UNIQUE KEY(`id`) PROPERTIES (\"enable_unique_key_merge_on_write\" = \"false\")";
        assert_eq!(detect_doris_model_from_create_ddl(explicit_mor), Some("UNIQUE_MOR"));

        let mow = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP UNIQUE KEY(`id`) PROPERTIES (\"enable_unique_key_merge_on_write\" = \"true\")";
        assert_eq!(detect_doris_model_from_create_ddl(mow), Some("UNIQUE"));
    }

    #[test]
    fn doris_split_sql_preserves_hints_conditionals_and_strips_hash_comments() {
        let sql = "# leading; comment\n/*!40101 SET NAMES utf8mb4 */; SELECT /*+ SET_VAR(query_timeout=30) */ 1; /* drop; comment */ TRUNCATE TABLE t;";
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0], "/*!40101 SET NAMES utf8mb4 */");
        assert_eq!(stmts[1], "SELECT /*+ SET_VAR(query_timeout=30) */ 1");
        assert_eq!(stmts[2], "TRUNCATE TABLE t");
    }

    #[test]
    fn selects_latest_schema_change_job_by_max_numeric_job_id_on_createtime_ties() {
        // Two jobs created in the same second: older job 9999 is FINISHED, newer job 10000 is RUNNING.
        // ORDER BY CreateTime DESC can return 9999 first; numeric max JobId MUST pick 10000!
        let jobs = vec![
            SchemaChangeJobRow {
                job_id: "9999".into(),
                state: "FINISHED".into(),
                msg: "".into(),
            },
            SchemaChangeJobRow {
                job_id: "10000".into(),
                state: "RUNNING".into(),
                msg: "".into(),
            },
            SchemaChangeJobRow {
                job_id: "9998".into(),
                state: "FINISHED".into(),
                msg: "".into(),
            },
        ];
        let latest = select_latest_schema_change_job(&jobs).unwrap();
        assert_eq!(latest.job_id, "10000");
        assert_eq!(latest.state, "RUNNING");
    }

    #[test]
    fn doris_watermark_classification_does_not_misclassify_negative_ints_or_uuids_as_date() {
        // Negative integer and hyphenated UUID MUST be Other (strict `>`), never DATE (`>=`)
        assert_eq!(
            classify_doris_watermark_kind("-5", None),
            DorisWatermarkKind::Other
        );
        assert_eq!(
            classify_doris_watermark_kind("550e8400-e29b-41d4-a716-446655440000", None),
            DorisWatermarkKind::Other
        );
        assert_eq!(
            classify_doris_watermark_kind("2026-13-40", None),
            DorisWatermarkKind::Other
        );
        // Valid ISO DATE / DATETIME without schema
        assert_eq!(
            classify_doris_watermark_kind("2026-12-06", None),
            DorisWatermarkKind::Date
        );
        assert_eq!(
            classify_doris_watermark_kind("2026-12-06 14:30:05.123456", None),
            DorisWatermarkKind::DateTime
        );
        // Explicit column data_type always wins (e.g. VARCHAR column holding a date-like string)
        assert_eq!(
            classify_doris_watermark_kind("2026-12-06", Some("varchar(32)")),
            DorisWatermarkKind::Other
        );
        assert_eq!(
            classify_doris_watermark_kind("2026-12-06", Some("DATEV2")),
            DorisWatermarkKind::Date
        );
        assert_eq!(
            classify_doris_watermark_kind("2026-12-06 14:30:05", Some("DATETIME(6)")),
            DorisWatermarkKind::DateTime
        );

        assert_eq!(
            classify_doris_watermark_kind("12345", Some("BIGINT")),
            DorisWatermarkKind::Numeric
        );
        assert_eq!(
            classify_doris_watermark_kind("12.34", Some("DECIMALV3(18, 2)")),
            DorisWatermarkKind::Numeric
        );

        // Numeric columns emit unquoted literals for precision & index pushdown
        let w_neg = format_doris_watermark_where("seq", Some("-5"), Some("10"), None, 60, None, Some("bigint"))
            .unwrap();
        assert_eq!(w_neg, "`seq` > -5 AND `seq` <= 10");

        // Non-numeric payload on numeric column still falls back to safe quoting
        let w_bad_num = format_doris_watermark_where(
            "seq",
            Some("1 OR 1=1"),
            None,
            None,
            0,
            None,
            Some("bigint"),
        )
        .unwrap();
        assert_eq!(w_bad_num, "`seq` > '1 OR 1=1'");

        let w_uuid = format_doris_watermark_where(
            "id",
            Some("550e8400-e29b-41d4-a716-446655440000"),
            None,
            None,
            0,
            None,
            None,
        )
        .unwrap();
        assert_eq!(w_uuid, "`id` > '550e8400-e29b-41d4-a716-446655440000'");

        let w_date = format_doris_watermark_where(
            "dt",
            Some("2026-12-06"),
            Some("2026-12-06"),
            None,
            0,
            None,
            Some("date"),
        )
        .unwrap();
        assert_eq!(w_date, "`dt` >= '2026-12-06' AND `dt` <= '2026-12-06'");
    }

    #[test]
    fn doris_quote_sql_string_escapes_special_characters() {
        assert_eq!(quote_doris_sql_string("ods_silkroad"), "'ods_silkroad'");
        assert_eq!(
            quote_doris_sql_string("a'b\\c\"d\ne\rf\x00g\x1ah"),
            "'a\\'b\\\\c\\\"d\\ne\\rf\\0g\\Zh'"
        );
    }

    #[test]
    fn doris_retryable_sql_error_matches_be_mem_limit_exceeded_only() {
        assert!(is_retryable_doris_sql_message(
            "errCode = 2, detailMessage = (127.0.0.1)[MEM_LIMIT_EXCEEDED]Cancel Top Memory task: because sys available memory less than low water mark. execute again after enough memory"
        ));
        assert!(is_retryable_doris_sql_message("Memory limit exceeded on BE"));
        assert!(is_retryable_doris_sql_message("Process has no memory available"));
        assert!(!is_retryable_doris_sql_message("Unknown table 'foo.bar'"));
        assert!(!is_retryable_doris_sql_message("Access denied for user"));
    }

    #[test]
    fn watermark_where_escapes_backslashes_and_model_detection_handles_spaces_starrocks_and_binary_cols() {
        // D-6: Watermark predicates use quote_doris_sql_string to prevent backslash SQL injection
        let inj_where = format_doris_watermark_where(
            "ts",
            Some("2026-01-01 00:00:00\\' OR 1=1 -- "),
            Some("2026-01-02 00:00:00\\"),
            Some("2026-01-01 00:00:00\\'"),
            60,
            None,
            Some("datetime"),
        )
        .unwrap();
        assert!(
            inj_where.contains("'2026-01-01 00:00:00\\\\\\' OR 1=1 -- '"),
            "where={}",
            inj_where
        );
        assert!(
            inj_where.contains("'2026-01-02 00:00:00\\\\'"),
            "where={}",
            inj_where
        );
        assert!(
            inj_where.contains("`ts` > '2026-01-01 00:00:00\\\\\\''"),
            "where={}",
            inj_where
        );

        // D-7: Optional whitespace before `(` and StarRocks `PRIMARY KEY (`
        let sr_pk = "CREATE TABLE `t` (`id` BIGINT) ENGINE=OLAP PRIMARY KEY (`id`) DISTRIBUTED BY HASH(`id`)";
        assert_eq!(detect_doris_model_from_create_ddl(sr_pk), Some("UNIQUE"));
        let spaced_uniq = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP UNIQUE KEY (`id`) PROPERTIES (\"enable_unique_key_merge_on_write\" = \"true\")";
        assert_eq!(detect_doris_model_from_create_ddl(spaced_uniq), Some("UNIQUE"));
        let spaced_dup = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP DUPLICATE KEY (`id`)";
        assert_eq!(detect_doris_model_from_create_ddl(spaced_dup), Some("DUPLICATE"));
        let spaced_agg = "CREATE TABLE `t` (`id` INT) ENGINE=OLAP AGGREGATE KEY\n  (`id`)";
        assert_eq!(detect_doris_model_from_create_ddl(spaced_agg), Some("AGGREGATE"));

        // D-7: DUPLICATE / AGGREGATE confirmed by SHOW CREATE TABLE clears tentative primary_keys
        let mut col = ColumnSchema::from_raw_type("id", "bigint");
        col.is_primary_key = true;
        col.pk_ordinal = Some(1);
        let mut cols = vec![col];
        let mut pks = vec!["id".to_string()];
        let mut model = Some("UNIQUE_MOR".to_string());
        apply_detected_doris_model(&mut model, &mut pks, &mut cols, spaced_dup);
        assert_eq!(model.as_deref(), Some("DUPLICATE"));
        assert!(pks.is_empty());
        assert!(!cols[0].is_primary_key);
        assert_eq!(cols[0].pk_ordinal, None);

        // D-7: Unified key column flag helper
        for flag in ["UNI", "PRI", "YES", "TRUE"] {
            assert!(is_doris_key_column_flag(flag));
        }
        assert!(!is_doris_key_column_flag("DUP"));
        assert!(!is_doris_key_column_flag("AGG"));

        // D-11: BINARY / VARBINARY (`MYSQL_TYPE_STRING` / `MYSQL_TYPE_VAR_STRING` + charset 63) -> Bytes
        assert_eq!(
            mysql_bytes_to_cell_by_meta(b"hello", Some(ColumnType::MYSQL_TYPE_STRING), false, true),
            CellValue::Bytes(b"hello".to_vec())
        );
        assert_eq!(
            mysql_bytes_to_cell_by_meta(
                b"hello",
                Some(ColumnType::MYSQL_TYPE_VAR_STRING),
                false,
                true
            ),
            CellValue::Bytes(b"hello".to_vec())
        );
        // Non-binary CHAR / VARCHAR still decode as String
        assert_eq!(
            mysql_bytes_to_cell_by_meta(
                b"hello",
                Some(ColumnType::MYSQL_TYPE_VAR_STRING),
                false,
                false
            ),
            CellValue::String("hello".into())
        );
    }

    #[test]
    fn detect_doris_model_ignores_comments_and_handles_space_before_paren() {
        let dup_with_comment = r#"
CREATE TABLE `t_dup` (
  `id` BIGINT COMMENT 'not a UNIQUE KEY(id) table'
) ENGINE=OLAP
DUPLICATE KEY (`id`)
DISTRIBUTED BY HASH(`id`) BUCKETS 1
"#;
        assert_eq!(
            detect_doris_model_from_create_ddl(dup_with_comment),
            Some("DUPLICATE")
        );

        let uniq_spaced = r#"
CREATE TABLE `t_uniq` (
  `id` BIGINT /* DUPLICATE KEY(id) */
) ENGINE=OLAP
UNIQUE KEY (`id`)
PROPERTIES (
  "enable_unique_key_merge_on_write" = "true"
)
"#;
        assert_eq!(
            detect_doris_model_from_create_ddl(uniq_spaced),
            Some("UNIQUE")
        );
    }
}
