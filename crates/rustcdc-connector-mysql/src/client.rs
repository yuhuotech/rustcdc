use anyhow::{anyhow, Context, Result};
use chrono::{Offset, Utc};
use chrono_tz::Tz;
use mysql_async::prelude::*;
use mysql_async::{Conn, OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, SslOpts, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};
use rustcdc_protocol::{BinlogPosition, CellValue, DataSourceSpec, EffectiveAdvancedParams};
use rustcdc_schema::{ColumnSchema, TableSchema};

pub(crate) fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Resolves an IANA timezone name (e.g. `Asia/Shanghai`, `America/New_York`, `UTC`) or
/// numeric offset (`+08:00`, `-05:00`) into `(optional_iana_name, numeric_offset_fallback)`.
/// Using the IANA name on servers with loaded timezone tables avoids frozen DST offsets, while
/// the numeric offset guarantees clean fallback on MySQL servers without timezone tables.
pub(crate) fn resolve_mysql_tz_candidates(tz_raw: &str) -> (Option<String>, String) {
    let trimmed = tz_raw.trim();
    if trimmed.is_empty() {
        return (None, "+08:00".to_string());
    }
    if (trimmed.starts_with('+') || trimmed.starts_with('-'))
        && trimmed.len() >= 5
        && trimmed.chars().skip(1).all(|c| c.is_ascii_digit() || c == ':')
    {
        return (None, trimmed.to_string());
    }
    if trimmed.eq_ignore_ascii_case("UTC") || trimmed.eq_ignore_ascii_case("Etc/UTC") {
        return (None, "+00:00".to_string());
    }
    if let Ok(tz) = trimmed.parse::<Tz>() {
        let secs = Utc::now().with_timezone(&tz).offset().fix().local_minus_utc();
        let sign = if secs < 0 { '-' } else { '+' };
        let abs = secs.unsigned_abs();
        let hh = abs / 3600;
        let mm = (abs % 3600) / 60;
        return (Some(tz.name().to_string()), format!("{}{:02}:{:02}", sign, hh, mm));
    }
    warn!("Unrecognized timezone '{}'; falling back to +08:00", trimmed);
    (None, "+08:00".to_string())
}

/// Resolves an IANA timezone name (e.g. `Asia/Shanghai`, `America/New_York`, `UTC`) or
/// numeric offset (`+08:00`, `-05:00`) into a MySQL `SET SESSION time_zone` offset string.
pub(crate) fn resolve_mysql_tz_offset(tz_raw: &str) -> String {
    resolve_mysql_tz_candidates(tz_raw).1
}

/// Splits multi-statement SQL scripts on `;` while respecting single/double/backtick quotes,
/// `#` / `--` line comments, and `/* ... */` block comments (preserving MySQL conditional `/*!...*/`
/// and optimizer hint `/*+...*/` comments verbatim).
pub fn split_sql_statements(raw_sql: &str) -> Vec<String> {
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

        // Not inside quotes or comments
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableStorageEstimate {
    pub estimated_rows: u64,
    pub data_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryLogFile {
    pub name: String,
    pub file_size: u64,
}

/// Computes exact pending binlog bytes between `current` worker position and `master` live head.
/// Returns `None` if filenames are unavailable (e.g. GTID-only before first Rotate) or purged.
pub fn compute_binlog_backlog_bytes(
    current: &BinlogPosition,
    master: &BinlogPosition,
    logs: &[BinaryLogFile],
) -> Option<u64> {
    if current.file.is_empty() || master.file.is_empty() {
        return None;
    }
    if current.file == master.file {
        return Some(master.pos.saturating_sub(current.pos));
    }
    let cur_idx = logs.iter().position(|f| f.name == current.file)?;
    let mst_idx = logs.iter().position(|f| f.name == master.file)?;
    if mst_idx < cur_idx {
        return Some(0);
    }
    let mut total = logs[cur_idx].file_size.saturating_sub(current.pos);
    for f in &logs[(cur_idx + 1)..mst_idx] {
        total = total.saturating_add(f.file_size);
    }
    total = total.saturating_add(master.pos);
    Some(total)
}

#[derive(Clone)]
pub struct MysqlClient {
    pool: Pool,
    ds: DataSourceSpec,
    sql_mode: Option<String>,
    foreign_key_checks: Option<bool>,
    session_sqls: Vec<String>,
    timezone: String,
    iana_tz_candidate: Option<String>,
    tz_offset_fallback: String,
    iana_tz_unsupported: Arc<AtomicBool>,
    query_timeout_secs: u64,
    connect_timeout_secs: u64,
    connect_max_retries: u32,
    tcp_keepalive_ms: u32,
    enable_time_adjuster: bool,
    even_dist_upper_bound: f64,
    ensured_databases: Arc<std::sync::Mutex<HashSet<String>>>,
}

impl MysqlClient {
    fn is_safe_sql_mode(mode: &str) -> bool {
        let trimmed = mode.trim();
        if trimmed.is_empty() {
            return true;
        }
        if trimmed.len() > 512 {
            return false;
        }
        trimmed.split(',').all(|part| {
            let p = part.trim();
            !p.is_empty()
                && p.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
    }

    fn build_init_sqls(
        timezone: &str,
        sql_mode: Option<&str>,
        foreign_key_checks: Option<bool>,
        session_sqls: &[String],
    ) -> Vec<String> {
        let tz_offset = resolve_mysql_tz_offset(timezone);
        let mut init_sqls = vec![
            "SET NAMES utf8mb4".to_string(),
            format!(
                "SET SESSION time_zone = '{}'",
                tz_offset.replace(['\'', '\\'], "")
            ),
        ];
        if let Some(mode) = sql_mode {
            if Self::is_safe_sql_mode(mode) {
                let normalized = mode
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
                    .join(",");
                init_sqls.push(format!("SET SESSION sql_mode = '{}'", normalized));
            } else {
                warn!("Ignoring unsafe MySQL sql_mode value in build_init_sqls");
            }
        }
        if let Some(fk) = foreign_key_checks {
            init_sqls.push(format!(
                "SET SESSION foreign_key_checks = {}",
                if fk { 1 } else { 0 }
            ));
        }
        for s in session_sqls {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                init_sqls.push(trimmed.to_string());
            }
        }
        init_sqls
    }

    pub fn connect(
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
        timezone: &str,
    ) -> Result<Self> {
        // Disable COM_RESET_CONNECTION on pool reuse: MySQL 5.7 resets session charset back to
        // character_set_server (often latin1) on COM_RESET_CONNECTION without re-running `init`,
        // which would silently corrupt UTF-8 Chinese text into `????`.
        // Running charset, time_zone, sql_mode, and user session_sqls in `init` executes once per
        // physical TCP connection instead of adding 2-4 RTTs on every pool checkout.
        let pool_opts = PoolOpts::default()
            .with_constraints(PoolConstraints::new(0, 12).unwrap())
            .with_inactive_connection_ttl(Duration::from_secs(60))
            .with_reset_connection(false);
        if let Some(mode) = adv.sql_mode.as_deref() {
            if !Self::is_safe_sql_mode(mode) {
                return Err(anyhow!(
                    "FATAL_POLICY_ERROR: 非法的 MySQL sql_mode 参数，仅允许逗号分隔的标识符列表"
                ));
            }
        }
        let init_sqls = Self::build_init_sqls(
            timezone,
            adv.sql_mode.as_deref(),
            adv.foreign_key_checks,
            &adv.session_sqls,
        );
        let tcp_keepalive_ms = adv
            .connect_keep_alive_interval_ms
            .unwrap_or(30_000)
            .clamp(1_000, 300_000) as u32;
        let mut builder = OptsBuilder::default()
            .ip_or_hostname(ds.host.clone())
            .tcp_port(ds.port)
            .user(Some(ds.username.clone()))
            .pass(Some(ds.password.clone()))
            .client_found_rows(true)
            .tcp_keepalive(Some(tcp_keepalive_ms))
            .max_allowed_packet(Some(128 * 1024 * 1024))
            .init(init_sqls)
            .pool_opts(pool_opts);
        if ds.verify_ssl {
            builder = builder.ssl_opts(SslOpts::default());
        }
        let (iana_tz_candidate, tz_offset_fallback) = resolve_mysql_tz_candidates(timezone);
        let pool = Pool::new(builder);
        Ok(Self {
            pool,
            ds: ds.clone(),
            sql_mode: adv.sql_mode.clone(),
            foreign_key_checks: adv.foreign_key_checks,
            session_sqls: adv.session_sqls.clone(),
            timezone: timezone.to_string(),
            iana_tz_candidate,
            tz_offset_fallback,
            iana_tz_unsupported: Arc::new(AtomicBool::new(false)),
            query_timeout_secs: adv.query_timeout_secs,
            connect_timeout_secs: adv.connect_timeout_secs.clamp(1, 600),
            connect_max_retries: adv.connect_max_retries.min(20),
            tcp_keepalive_ms,
            enable_time_adjuster: adv.enable_time_adjuster,
            even_dist_upper_bound: adv.split_key_even_distribution_factor_upper_bound.max(1.0),
            ensured_databases: Arc::new(std::sync::Mutex::new(HashSet::new())),
        })
    }

    pub fn enable_time_adjuster(&self) -> bool {
        self.enable_time_adjuster
    }

    pub fn even_dist_upper_bound(&self) -> f64 {
        self.even_dist_upper_bound
    }

    async fn apply_session_timezone(&self, conn: &mut Conn) -> Result<()> {
        let Some(iana) = self.iana_tz_candidate.as_deref() else {
            return Ok(());
        };
        if self.iana_tz_unsupported.load(Ordering::Relaxed) {
            return Ok(());
        }
        // Respect explicit user session_sqls overriding time_zone.
        if self
            .session_sqls
            .iter()
            .any(|s| s.to_ascii_lowercase().contains("time_zone"))
        {
            return Ok(());
        }
        let sql = format!(
            "SET SESSION time_zone = '{}'",
            iana.replace(['\'', '\\'], "")
        );
        if let Err(e) = conn.query_drop(sql).await {
            // Only latch `iana_tz_unsupported` on MySQL ER_UNKNOWN_TIME_ZONE (1298);
            // propagate transient transport/disconnect/timeout errors so healthy servers aren't
            // permanently downgraded to fixed numeric offsets!
            let is_unknown_tz = matches!(
                &e,
                mysql_async::Error::Server(se) if se.code == 1298
            );
            if is_unknown_tz {
                debug!(
                    "MySQL server rejected IANA time_zone '{}' (code=1298); caching fallback offset '{}'",
                    iana, self.tz_offset_fallback
                );
                self.iana_tz_unsupported.store(true, Ordering::Relaxed);
                conn.query_drop(format!(
                    "SET SESSION time_zone = '{}'",
                    self.tz_offset_fallback.replace(['\'', '\\'], "")
                ))
                .await
                .with_context(|| {
                    format!(
                        "Failed to apply fallback MySQL time_zone '{}'",
                        self.tz_offset_fallback
                    )
                })?;
                return Ok(());
            }
            return Err(e).with_context(|| {
                format!("Failed to apply MySQL session time_zone '{}'", iana)
            });
        }
        Ok(())
    }

    /// Opens an isolated non-pooled MySQL connection (`Conn::new`) initialized with the same
    /// session settings. Dropping this connection always closes the TCP socket instead of returning
    /// it to the shared pool — preventing dirty uncommitted transactions, altered lock timeouts,
    /// or `KILL QUERY` races from contaminating other operations (CORE-P0-06).
    pub async fn open_dedicated_conn(&self) -> Result<Conn> {
        let init_sqls = Self::build_init_sqls(
            &self.timezone,
            self.sql_mode.as_deref(),
            self.foreign_key_checks,
            &self.session_sqls,
        );
        let mut builder = OptsBuilder::default()
            .ip_or_hostname(self.ds.host.clone())
            .tcp_port(self.ds.port)
            .user(Some(self.ds.username.clone()))
            .pass(Some(self.ds.password.clone()))
            .client_found_rows(true)
            .tcp_keepalive(Some(self.tcp_keepalive_ms))
            .max_allowed_packet(Some(128 * 1024 * 1024))
            .init(init_sqls);
        if self.ds.verify_ssl {
            builder = builder.ssl_opts(SslOpts::default());
        }
        let total_attempts = self.connect_max_retries.saturating_add(1).max(1);
        let timeout_secs = self.connect_timeout_secs.max(1);
        let mut last_err: Option<anyhow::Error> = None;
        let mut conn_opt: Option<Conn> = None;
        for attempt in 1..=total_attempts {
            match tokio::time::timeout(
                Duration::from_secs(timeout_secs),
                Conn::new(builder.clone()),
            )
            .await
            {
                Ok(Ok(c)) => {
                    conn_opt = Some(c);
                    break;
                }
                Ok(Err(e)) => {
                    let wrapped = anyhow!(
                        "MySQL dedicated connect failed: {}:{}: {}",
                        self.ds.host,
                        self.ds.port,
                        e
                    );
                    if attempt < total_attempts {
                        let backoff_ms = (500u64 << (attempt - 1).min(4)).min(8_000);
                        warn!(
                            "MySQL dedicated connect attempt {}/{} failed ({}:{}); retrying in {}ms: {}",
                            attempt, total_attempts, self.ds.host, self.ds.port, backoff_ms, e
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                    last_err = Some(wrapped);
                }
                Err(_) => {
                    let wrapped = anyhow!(
                        "MySQL dedicated connect timed out after {}s: {}:{}",
                        timeout_secs,
                        self.ds.host,
                        self.ds.port
                    );
                    if attempt < total_attempts {
                        let backoff_ms = (500u64 << (attempt - 1).min(4)).min(8_000);
                        warn!(
                            "MySQL dedicated connect attempt {}/{} timed out after {}s ({}:{}); retrying in {}ms",
                            attempt, total_attempts, timeout_secs, self.ds.host, self.ds.port, backoff_ms
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                    last_err = Some(wrapped);
                }
            }
        }
        let mut conn = match conn_opt {
            Some(c) => c,
            None => return Err(last_err.unwrap_or_else(|| anyhow!("MySQL dedicated connect failed"))),
        };
        self.apply_session_timezone(&mut conn).await?;
        if self.query_timeout_secs > 0 && self.query_timeout_secs <= 86_400 {
            let ms = self.query_timeout_secs.saturating_mul(1000);
            if let Err(e) = conn
                .query_drop(format!("SET SESSION max_execution_time = {}", ms))
                .await
            {
                debug!("SET SESSION max_execution_time ignored: {}", e);
            }
        }
        Ok(conn)
    }

    pub fn ds(&self) -> &DataSourceSpec {
        &self.ds
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub async fn get_initialized_conn(&self) -> Result<Conn> {
        let mut conn = tokio::time::timeout(Duration::from_secs(20), self.pool.get_conn())
            .await
            .map_err(|_| {
                anyhow!(
                    "MySQL connect timed out after 20s: {}:{}",
                    self.ds.host,
                    self.ds.port
                )
            })?
            .with_context(|| format!("MySQL connect failed: {}:{}", self.ds.host, self.ds.port))?;
        self.apply_session_timezone(&mut conn).await?;
        // Apply max_execution_time best-effort (unsupported on MariaDB / MySQL < 5.7.8)
        if self.query_timeout_secs > 0 && self.query_timeout_secs <= 86_400 {
            let ms = self.query_timeout_secs.saturating_mul(1000);
            if let Err(e) = conn
                .query_drop(format!("SET SESSION max_execution_time = {}", ms))
                .await
            {
                debug!("SET SESSION max_execution_time ignored: {}", e);
            }
        }
        let _ = (&self.sql_mode, &self.session_sqls);
        Ok(conn)
    }

    pub async fn ping(&self) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        let _: Option<i64> = conn.query_first("SELECT 1").await?;
        Ok(())
    }

    /// Returns a stable physical server identifier (`@@server_uuid`, falling back to `@@hostname:@@port`)
    /// so aliased endpoints pointing to the same MySQL instance are reliably detected (P0-1).
    pub async fn server_identity(&self) -> Result<String> {
        let mut conn = self.get_initialized_conn().await?;
        let row: Option<(Option<String>, Option<String>, Option<u16>)> =
            match conn.query_first("SELECT @@server_uuid, @@hostname, @@port").await {
                Ok(r) => r,
                Err(e) => {
                    debug!(
                        "SELECT @@server_uuid failed ({}), falling back to @@hostname, @@port",
                        e
                    );
                    let hp: Option<(Option<String>, Option<u16>)> = conn
                        .query_first("SELECT @@hostname, @@port")
                        .await
                        .ok()
                        .flatten();
                    hp.map(|(h, p)| (None, h, p))
                }
            };
        if let Some((uuid, host, port)) = row {
            if let Some(u) = uuid.map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty()) {
                return Ok(format!("mysql:uuid:{}", u));
            }
            if let (Some(h), Some(p)) = (host, port) {
                return Ok(format!("mysql:host:{}:{}", h.trim().to_ascii_lowercase(), p));
            }
        }
        Ok(format!(
            "mysql:addr:{}:{}",
            self.ds.host.trim().to_ascii_lowercase(),
            self.ds.port
        ))
    }

    /// Checks whether a MySQL table has triggers or incoming/outgoing foreign keys that would be
    /// silently lost or broken by `CREATE TABLE ... LIKE` + `RENAME TABLE` atomic swap.
    pub async fn list_table_triggers_and_fks(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Vec<String>> {
        let mut conn = self.get_initialized_conn().await?;
        let mut deps = Vec::new();
        let triggers: Vec<String> = conn
            .exec(
                "SELECT TRIGGER_NAME FROM information_schema.TRIGGERS \
                 WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?",
                (database, table),
            )
            .await
            .context("query information_schema.TRIGGERS failed")?;
        for t in triggers {
            deps.push(format!("trigger:{}", t));
        }
        let fks: Vec<String> = conn
            .exec(
                "SELECT DISTINCT CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE \
                 WHERE REFERENCED_TABLE_NAME IS NOT NULL AND (\
                   (TABLE_SCHEMA = ? AND TABLE_NAME = ?) OR \
                   (REFERENCED_TABLE_SCHEMA = ? AND REFERENCED_TABLE_NAME = ?)\
                 )",
                (database, table, database, table),
            )
            .await
            .context("query information_schema.KEY_COLUMN_USAGE for foreign keys failed")?;
        for fk in fks {
            deps.push(format!("foreign_key:{}", fk));
        }
        Ok(deps)
    }

    /// Acquires a dedicated non-pooled connection with `innodb_lock_wait_timeout`,
    /// `lock_wait_timeout` (MDL metadata locks), and `max_execution_time` clamped to `max_secs`
    /// so an in-flight write blocked on locks aborts before lease expiry without polluting the
    /// shared connection pool or risking `KILL QUERY` hitting a reused pooled connection (CORE-P0-2).
    pub async fn get_initialized_conn_with_write_deadline(
        &self,
        max_secs: u64,
    ) -> Result<(Conn, u32)> {
        let clamped_secs = max_secs.clamp(1, 3600);
        let mut conn = self.open_dedicated_conn().await?;
        let conn_id = conn.id();
        let _ = conn
            .query_drop(format!(
                "SET SESSION innodb_lock_wait_timeout = {}",
                clamped_secs
            ))
            .await;
        let _ = conn
            .query_drop(format!("SET SESSION lock_wait_timeout = {}", clamped_secs))
            .await;
        let _ = conn
            .query_drop(format!(
                "SET SESSION max_execution_time = {}",
                clamped_secs.saturating_mul(1000)
            ))
            .await;
        Ok((conn, conn_id))
    }

    /// Best-effort server-side `KILL CONNECTION <conn_id>` (falling back to `KILL QUERY <conn_id>`)
    /// used when a lease deadline expires mid-write on a dedicated connection so an in-flight
    /// transaction is forcibly terminated on MySQL instead of committing late.
    pub async fn kill_connection(&self, conn_id: u32) {
        if conn_id == 0 {
            return;
        }
        if let Ok(Ok(mut killer)) =
            tokio::time::timeout(Duration::from_secs(3), self.pool.get_conn()).await
        {
            let conn_killed = matches!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    killer.query_drop(format!("KILL CONNECTION {}", conn_id)),
                )
                .await,
                Ok(Ok(()))
            );
            if !conn_killed {
                let _ = tokio::time::timeout(
                    Duration::from_secs(3),
                    killer.query_drop(format!("KILL QUERY {}", conn_id)),
                )
                .await;
            }
        }
    }

    /// Best-effort server-side `KILL QUERY <conn_id>` used when a lease deadline expires mid-write
    /// so an in-flight blocked transaction is forcibly aborted on MySQL instead of committing late.
    pub async fn kill_connection_query(&self, conn_id: u32) {
        if conn_id == 0 {
            return;
        }
        if let Ok(Ok(mut killer)) =
            tokio::time::timeout(Duration::from_secs(3), self.pool.get_conn()).await
        {
            let _ = tokio::time::timeout(
                Duration::from_secs(3),
                killer.query_drop(format!("KILL QUERY {}", conn_id)),
            )
            .await;
        }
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

    pub async fn read_master_status(&self) -> Result<BinlogPosition> {
        let mut conn = self.get_initialized_conn().await?;
        // MySQL 8.4 LTS removed `SHOW MASTER STATUS` in favor of `SHOW BINARY LOG STATUS`.
        let row: Option<Row> = match conn.query_first("SHOW BINARY LOG STATUS").await {
            Ok(r) => r,
            Err(_) => conn
                .query_first("SHOW MASTER STATUS")
                .await
                .context("SHOW BINARY LOG STATUS / SHOW MASTER STATUS failed (check REPLICATION CLIENT privilege)")?,
        };
        let row = row.ok_or_else(|| {
            anyhow!("SHOW BINARY LOG STATUS / SHOW MASTER STATUS returned empty (log_bin may be OFF)")
        })?;
        let file = row_str(&row, 0);
        let pos = row_opt_u64(&row, 1).unwrap_or(4);
        let gtid: Option<String> = if row.len() >= 5 {
            row_opt_str(&row, 4)
                .map(|s| s.replace(['\n', '\r', ' '], ""))
                .filter(|s| !s.is_empty())
        } else {
            None
        };
        Ok(BinlogPosition {
            file,
            pos,
            gtid_set: gtid,
        })
    }

    /// Reads MySQL's `@@global.binlog_row_image` (typically `FULL`, `MINIMAL`, or `NOBLOB`).
    pub async fn read_binlog_row_image(&self) -> Result<String> {
        let mut conn = self.get_initialized_conn().await?;
        let val: Option<Option<String>> = conn
            .query_first("SELECT @@global.binlog_row_image")
            .await
            .context("failed to query @@global.binlog_row_image")?;
        Ok(val
            .flatten()
            .unwrap_or_else(|| "FULL".to_string())
            .trim()
            .to_ascii_uppercase())
    }

    pub async fn read_binary_logs(&self) -> Result<Vec<BinaryLogFile>> {
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<Row> = conn
            .query("SHOW BINARY LOGS")
            .await
            .context("SHOW BINARY LOGS failed (check REPLICATION CLIENT privilege)")?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row_str(&row, 0);
            let file_size = row_opt_u64(&row, 1).unwrap_or(0);
            if !name.is_empty() {
                out.push(BinaryLogFile { name, file_size });
            }
        }
        Ok(out)
    }

    /// Reads `table_rows` and `data_length` from `information_schema.tables` for all target databases
    /// in a single non-locking query (~20-50ms even for 500+ tables). Keys are `(db.to_lowercase(), table.to_lowercase())`.
    pub async fn fetch_table_estimates_batch(
        &self,
        databases: &[String],
    ) -> Result<HashMap<(String, String), TableStorageEstimate>> {
        let mut out = HashMap::new();
        if databases.is_empty() {
            return Ok(out);
        }
        let mut uniq: Vec<String> = databases
            .iter()
            .map(|d| d.trim().to_string())
            .filter(|d| !d.is_empty())
            .collect();
        uniq.sort();
        uniq.dedup();
        if uniq.is_empty() {
            return Ok(out);
        }
        let placeholders = vec!["?"; uniq.len()].join(", ");
        let sql = format!(
            "SELECT table_schema, table_name, COALESCE(table_rows, 0), COALESCE(data_length, 0) \
             FROM information_schema.tables \
             WHERE table_type = 'BASE TABLE' AND table_schema IN ({})",
            placeholders
        );
        let params: Vec<Value> = uniq.into_iter().map(Value::from).collect();
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<Row> = conn
            .exec(sql, params)
            .await
            .context("query MySQL information_schema.tables estimates failed")?;
        for row in rows {
            let db = row_str(&row, 0);
            let tbl = row_str(&row, 1);
            let est_rows = row_opt_u64(&row, 2).unwrap_or(0);
            let data_bytes = row_opt_u64(&row, 3).unwrap_or(0);
            out.insert(
                (db.to_ascii_lowercase(), tbl.to_ascii_lowercase()),
                TableStorageEstimate {
                    estimated_rows: est_rows,
                    data_bytes,
                },
            );
        }
        Ok(out)
    }

    pub async fn list_databases(&self) -> Result<Vec<String>> {
        let mut conn = self.get_initialized_conn().await?;
        let dbs: Vec<String> = conn
            .query("SHOW DATABASES")
            .await
            .context("MySQL SHOW DATABASES failed")?;
        Ok(dbs
            .into_iter()
            .filter(|d| !rustcdc_schema::is_system_database(d))
            .collect())
    }

    pub async fn list_tables(&self, database: &str) -> Result<Vec<String>> {
        let mut conn = self.get_initialized_conn().await?;
        let tables: Vec<String> = conn
            .exec(
                "SELECT table_name FROM information_schema.tables \
                 WHERE table_schema = ? AND table_type = 'BASE TABLE' \
                 ORDER BY table_name",
                (database,),
            )
            .await
            .with_context(|| format!("MySQL list_tables failed for database `{}`", database))?;
        Ok(tables)
    }

    pub async fn introspect_table_schema(&self, database: &str, table: &str) -> Result<TableSchema> {
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<Row> = conn
            .exec(
                "SELECT column_name, data_type, column_type, character_maximum_length, \
                        numeric_precision, numeric_scale, datetime_precision, is_nullable, \
                        column_default, column_key, extra, column_comment \
                 FROM information_schema.columns \
                 WHERE table_schema = ? AND table_name = ? \
                 ORDER BY ordinal_position",
                (database, table),
            )
            .await
            .with_context(|| {
                format!(
                    "query MySQL information_schema.columns failed for {}.{}",
                    database, table
                )
            })?;
        if rows.is_empty() {
            return Err(anyhow!("MySQL table {}.{} not found", database, table));
        }

        // Query exact PRIMARY KEY ordinal order from key_column_usage (never swallow errors!)
        let pk_raw_rows: Vec<Row> = conn
            .exec(
                "SELECT column_name FROM information_schema.key_column_usage \
                 WHERE table_schema = ? AND table_name = ? AND constraint_name = 'PRIMARY' \
                 ORDER BY ordinal_position",
                (database, table),
            )
            .await
            .with_context(|| {
                format!(
                    "query PRIMARY KEY metadata failed for MySQL {}.{}",
                    database, table
                )
            })?;
        let pk_rows: Vec<String> = pk_raw_rows
            .iter()
            .map(|r| row_str(r, 0))
            .filter(|s| !s.is_empty())
            .collect();

        // Query UNIQUE non-PK indexes so PK-less tables with unique keys are recognized.
        // Any index with a NULL/empty column_name (MySQL 8.0 functional UNIQUE index) MUST be
        // discarded in its entirety so we never truncate it to a non-unique prefix (CORE-P0-9).
        let uk_raw_rows: Vec<Row> = conn
            .exec(
                "SELECT index_name, column_name FROM information_schema.statistics \
                 WHERE table_schema = ? AND table_name = ? AND non_unique = 0 AND index_name != 'PRIMARY' \
                 ORDER BY index_name, seq_in_index",
                (database, table),
            )
            .await
            .with_context(|| {
                format!(
                    "query UNIQUE index metadata failed for MySQL {}.{}",
                    database, table
                )
            })?;
        let uk_pairs: Vec<(String, Option<String>)> = uk_raw_rows
            .iter()
            .map(|r| (row_str(r, 0), row_opt_str(r, 1)))
            .collect();
        let raw_unique_keys = collect_valid_unique_keys(&uk_pairs);

        let tbl_comment: Option<String> = conn
            .exec_first::<Row, _, _>(
                "SELECT table_comment FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                (database, table),
            )
            .await
            .ok()
            .flatten()
            .and_then(|r| row_opt_str(&r, 0));

        let mut columns = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row_str(&row, 0);
            let _dt = row_str(&row, 1);
            let ct = row_str(&row, 2);
            let clen = row_opt_u64(&row, 3);
            let nprec = row_opt_u32(&row, 4);
            let nscale = row_opt_u32(&row, 5);
            let dtprec = row_opt_u8(&row, 6);
            let is_null = row_opt_str(&row, 7).unwrap_or_else(|| "YES".into());
            let cdef = row_opt_str(&row, 8);
            let ckey = row_str(&row, 9);
            let extra = row_str(&row, 10);
            let cmt = row_opt_str(&row, 11);

            let extra_upper = extra.to_ascii_uppercase();
            // Oracle MySQL 5.7/8.0 & TXSQL DO include VIRTUAL GENERATED columns in Binlog
            // TableMapEvent/RowsEvent (with computed values when binlog_row_image=FULL), so keep
            // them in `columns` to preserve 1:1 ordinal alignment and sync their values just like
            // WeData/InLong. Tag `is_virtual_generated` so MariaDB fallback in `consumer.rs` and
            // MySQL-target writers can handle them accurately.
            let is_virtual_gen = extra_upper.contains("VIRTUAL GENERATED");

            let mut col = ColumnSchema::from_raw_type(name.clone(), ct);
            if clen.is_some() {
                col.char_max_len = clen;
            }
            if nprec.is_some() {
                col.numeric_precision = nprec;
            }
            if nscale.is_some() {
                col.numeric_scale = nscale;
            }
            if dtprec.is_some() {
                col.datetime_precision = dtprec;
            }
            col.nullable = is_null.eq_ignore_ascii_case("YES");
            col.default_value = cdef;
            col.default_is_expr = extra_upper.contains("DEFAULT_GENERATED");
            col.auto_increment = extra.to_ascii_lowercase().contains("auto_increment");
            col.is_generated = is_mysql_generated_extra(&extra_upper);
            col.is_virtual_generated = is_virtual_gen;
            col.comment = cmt;

            if let Some(pos) = pk_rows.iter().position(|pk| pk.eq_ignore_ascii_case(&name)) {
                col.is_primary_key = true;
                col.pk_ordinal = Some(pos as u32 + 1);
            } else if pk_rows.is_empty() && ckey.eq_ignore_ascii_case("PRI") {
                col.is_primary_key = true;
            }
            columns.push(col);
        }

        let primary_keys = if !pk_rows.is_empty() {
            pk_rows
        } else {
            columns
                .iter()
                .filter(|c| c.is_primary_key)
                .map(|c| c.name.clone())
                .collect()
        };

        // Exclude any UNIQUE index referencing a skipped VIRTUAL GENERATED column so writers
        // never choose an unmaterialized column as fallback unique key.
        let unique_keys = filter_unique_keys_by_columns(raw_unique_keys, &columns);

        Ok(TableSchema {
            database: database.to_string(),
            table: table.to_string(),
            columns,
            primary_keys,
            unique_keys,
            comment: tbl_comment,
            table_model: Some(if self.ds.engine_type == rustcdc_protocol::EngineType::Oceanbase {
                "OCEANBASE".to_string()
            } else {
                "MYSQL".to_string()
            }),
        })
    }

    pub fn is_oceanbase(&self) -> bool {
        self.ds.engine_type == rustcdc_protocol::EngineType::Oceanbase
    }

    pub async fn list_table_indexes(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Vec<rustcdc_schema::TableIndexMeta>> {
        let mut conn = self.get_initialized_conn().await?;
        let idx_rows: Vec<Row> = conn
            .exec(
                "SELECT index_name, non_unique, column_name FROM information_schema.statistics \
                 WHERE table_schema = ? AND table_name = ? AND index_name != 'PRIMARY' \
                 ORDER BY index_name, seq_in_index",
                (database, table),
            )
            .await
            .with_context(|| format!("MySQL list_table_indexes failed on {}.{}", database, table))?;
        let mut sec_idx_map: std::collections::BTreeMap<String, (bool, Vec<String>)> =
            std::collections::BTreeMap::new();
        for r in idx_rows {
            let idx_name = row_str(&r, 0);
            let non_unique = row_opt_u64(&r, 1).unwrap_or(1);
            if let Some(col_name) = row_opt_str(&r, 2).filter(|s| !s.is_empty()) {
                let entry = sec_idx_map
                    .entry(idx_name)
                    .or_insert_with(|| (non_unique == 0, Vec::new()));
                entry.1.push(col_name);
            }
        }
        Ok(sec_idx_map
            .into_iter()
            .map(|(name, (unique, columns))| rustcdc_schema::TableIndexMeta {
                name,
                columns,
                unique,
                primary: false,
            })
            .collect())
    }

    pub async fn count_rows(&self, database: &str, table: &str, where_clause: Option<&str>) -> Result<i64> {
        let mut conn = self.get_initialized_conn().await?;
        let mut sql = format!(
            "SELECT COUNT(*) FROM `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        if let Some(w) = where_clause.map(str::trim).filter(|s| !s.is_empty()) {
            sql.push_str(" WHERE ");
            sql.push_str(w);
        }
        let cnt: Option<i64> = conn
            .query_first(sql)
            .await
            .with_context(|| format!("MySQL count_rows failed for {}.{}", database, table))?;
        Ok(cnt.unwrap_or(0))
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
        let sql = format!(
            "CREATE DATABASE IF NOT EXISTS `{}` DEFAULT CHARACTER SET utf8mb4",
            database.replace('`', "``")
        );
        conn.query_drop(sql)
            .await
            .with_context(|| format!("ensure MySQL database `{}` failed", database))?;
        if let Ok(mut g) = self.ensured_databases.lock() {
            g.insert(key);
        }
        Ok(())
    }

    pub async fn execute_sql(&self, sql: &str) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        conn.query_drop(sql)
            .await
            .with_context(|| format!("MySQL SQL failed: {}", truncate_chars(sql, 300)))
    }

    pub async fn query_records(&self, sql: &str) -> Result<Vec<rustcdc_protocol::RowRecord>> {
        let mut conn = self.get_initialized_conn().await?;
        let rows: Vec<Row> = conn
            .query(sql)
            .await
            .with_context(|| format!("MySQL query_records failed: {}", truncate_chars(sql, 300)))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let cols_meta = row.columns_ref();
            let mut columns = Vec::with_capacity(cols_meta.len());
            let mut values = Vec::with_capacity(cols_meta.len());
            for (i, cm) in cols_meta.iter().enumerate() {
                columns.push(cm.name_str().to_string());
                values.push(mysql_value_to_cell(row.as_ref(i), None));
            }
            out.push(rustcdc_protocol::RowRecord { columns, values });
        }
        Ok(out)
    }

    pub async fn execute_statements(&self, raw_sql: &str) -> Result<()> {
        let mut conn = self.get_initialized_conn().await?;
        for s in split_sql_statements(raw_sql) {
            conn.query_drop(&s)
                .await
                .with_context(|| format!("MySQL statement failed: {}", truncate_chars(&s, 200)))?;
        }
        Ok(())
    }

    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    pub fn query_timeout_secs(&self) -> u64 {
        self.query_timeout_secs
    }
}

pub fn row_opt_str(row: &Row, idx: usize) -> Option<String> {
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

pub fn row_str(row: &Row, idx: usize) -> String {
    row_opt_str(row, idx).unwrap_or_default()
}

pub fn row_opt_u64(row: &Row, idx: usize) -> Option<u64> {
    match row.as_ref(idx)? {
        Value::UInt(u) => Some(*u),
        Value::Int(i) if *i >= 0 => Some(*i as u64),
        Value::Bytes(b) => std::str::from_utf8(b).ok()?.trim().parse::<u64>().ok(),
        _ => None,
    }
}

pub fn row_opt_u32(row: &Row, idx: usize) -> Option<u32> {
    row_opt_u64(row, idx).and_then(|v| u32::try_from(v).ok())
}

pub fn row_opt_u8(row: &Row, idx: usize) -> Option<u8> {
    row_opt_u64(row, idx).and_then(|v| u8::try_from(v).ok())
}

fn zero_date_cell(col_schema: Option<&ColumnSchema>, is_date_only: bool) -> CellValue {
    // Align with WeData/JDBC convertToNull: nullable non-PK zero-dates become SQL NULL,
    // while NOT NULL or PK columns fall back to 1970-01-01 so Doris accepts the row.
    if col_schema.is_some_and(|c| c.nullable && !c.is_primary_key) {
        return CellValue::Null;
    }
    if is_date_only {
        CellValue::String("1970-01-01".to_string())
    } else {
        CellValue::String("1970-01-01 00:00:00".to_string())
    }
}

fn is_zero_date_str(s: &str) -> bool {
    let trimmed = s.trim();
    if trimmed.len() < 10 {
        return false;
    }
    let date_part = &trimmed[..10];
    let bytes = date_part.as_bytes();
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    &date_part[0..4] == "0000" || &date_part[5..7] == "00" || &date_part[8..10] == "00"
}

/// Normalizes MySQL TIME strings across text protocol (`Value::Bytes`) and binary/binlog protocol
/// (`Value::Time`) by stripping redundant trailing fractional zeros (`00:00:00.000000` -> `00:00:00`,
/// `00:01:01.560000` -> `00:01:01.56`), matching WeData/InLong output.
fn normalize_mysql_time_str(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((base, frac)) = trimmed.split_once('.') {
        let stripped = frac.trim_end_matches('0');
        if stripped.is_empty() {
            base.to_string()
        } else {
            format!("{}.{}", base, stripped)
        }
    } else {
        trimmed.to_string()
    }
}

/// Debezium-compatible 2-digit year adjuster (`debezium.enable.time.adjuster`).
/// When `enabled == true` (default): maps 2-digit years `1..=69` -> `2000 + y` (e.g. `0002` -> `2002`)
/// and `70..=99` -> `1900 + y` (e.g. `85` -> `1985`), leaving `0` (`0000`) untouched.
/// When `enabled == false`: keeps the raw database year untouched.
pub fn adjust_two_digit_year(y: u16, enabled: bool) -> u16 {
    if !enabled {
        return y;
    }
    if (1..=69).contains(&y) {
        y + 2000
    } else if (70..=99).contains(&y) {
        y + 1900
    } else {
        y
    }
}

pub fn adjust_two_digit_year_i64(y: i64, enabled: bool) -> i64 {
    if !enabled {
        return y;
    }
    if (1..=69).contains(&y) {
        y + 2000
    } else if (70..=99).contains(&y) {
        y + 1900
    } else {
        y
    }
}

/// Adjusts a leading 4-digit year in a MySQL `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` text string when
/// `debezium.enable.time.adjuster=true` and year is in `1..=99` (e.g. `0002-05-01` -> `2002-05-01`).
pub fn adjust_temporal_string_year(s: &str, enabled: bool) -> String {
    if !enabled || s.len() < 10 {
        return s.to_string();
    }
    let bytes = s.as_bytes();
    if bytes[4] == b'-' && bytes[7] == b'-' {
        if let Ok(y) = s[..4].parse::<u16>() {
            let adj = adjust_two_digit_year(y, true);
            if adj != y {
                return format!("{:04}{}", adj, &s[4..]);
            }
        }
    }
    s.to_string()
}

pub fn mysql_value_to_cell(v: Option<&Value>, col_schema: Option<&ColumnSchema>) -> CellValue {
    mysql_value_to_cell_with_opts(v, col_schema, true)
}

pub fn mysql_value_to_cell_with_opts(
    v: Option<&Value>,
    col_schema: Option<&ColumnSchema>,
    enable_time_adjuster: bool,
) -> CellValue {
    match v {
        None | Some(Value::NULL) => CellValue::Null,
        Some(Value::Int(i)) => CellValue::Int(*i),
        Some(Value::UInt(u)) => CellValue::UInt(*u),
        Some(Value::Float(f)) => CellValue::Float(*f as f64),
        Some(Value::Double(d)) => CellValue::Float(*d),
        Some(Value::Bytes(b)) => {
            if let Some(cs) = col_schema {
                match cs.data_type.as_str() {
                    "bit" => {
                        let bits = cs.char_max_len.unwrap_or(1);
                        let mut acc: u64 = 0;
                        for byte in b {
                            acc = (acc << 8) | (*byte as u64);
                        }
                        return if bits == 1 {
                            CellValue::Bool(acc != 0)
                        } else {
                            CellValue::UInt(acc)
                        };
                    }
                    // Binary / BLOB / Spatial types MUST remain raw Bytes even if bytes happen to be valid UTF-8
                    "binary"
                    | "varbinary"
                    | "tinyblob"
                    | "blob"
                    | "mediumblob"
                    | "longblob"
                    | "geometry"
                    | "point"
                    | "linestring"
                    | "polygon"
                    | "multipoint"
                    | "multilinestring"
                    | "multipolygon"
                    | "geometrycollection"
                    | "geomcollection" => {
                        return CellValue::Bytes(b.clone());
                    }
                    "year" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            let trimmed = s.trim();
                            if let Ok(i) = trimmed.parse::<i64>() {
                                return CellValue::Int(adjust_two_digit_year_i64(
                                    i,
                                    enable_time_adjuster,
                                ));
                            }
                        }
                    }
                    "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            let trimmed = s.trim();
                            if cs.is_unsigned {
                                if let Ok(u) = trimmed.parse::<u64>() {
                                    return CellValue::UInt(u);
                                }
                            } else if let Ok(i) = trimmed.parse::<i64>() {
                                return CellValue::Int(i);
                            } else if let Ok(u) = trimmed.parse::<u64>() {
                                return CellValue::UInt(u);
                            }
                        }
                    }
                    "float" | "double" | "real" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            if let Ok(f) = s.trim().parse::<f64>() {
                                return CellValue::Float(f);
                            }
                        }
                    }
                    "decimal" | "numeric" | "dec" | "fixed" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            return CellValue::Decimal(s.to_string());
                        }
                    }
                    "json" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            if let Ok(jv) = serde_json::from_str::<serde_json::Value>(s) {
                                return CellValue::Json(jv);
                            }
                            return CellValue::String(s.to_string());
                        }
                    }
                    "date" | "datetime" | "timestamp" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            if is_zero_date_str(s) {
                                return zero_date_cell(col_schema, cs.data_type == "date");
                            }
                            return CellValue::String(adjust_temporal_string_year(
                                s,
                                enable_time_adjuster,
                            ));
                        }
                    }
                    "time" => {
                        if let Ok(s) = std::str::from_utf8(b) {
                            return CellValue::String(normalize_mysql_time_str(s));
                        }
                    }
                    _ => {}
                }
            }
            match std::str::from_utf8(b) {
                Ok(s) => CellValue::String(s.to_string()),
                Err(_) => CellValue::Bytes(b.clone()),
            }
        }
        Some(Value::Date(y, m, d, hh, mm, ss, us)) => {
            let is_date_only = col_schema
                .map(|c| c.data_type == "date")
                .unwrap_or(*hh == 0 && *mm == 0 && *ss == 0 && *us == 0);
            // Handle MySQL zero-date and partial zero-date (e.g. 2020-00-00) safely
            if *y == 0 || *m == 0 || *d == 0 {
                return zero_date_cell(col_schema, is_date_only);
            }
            let eff_y = adjust_two_digit_year(*y, enable_time_adjuster);
            if is_date_only {
                CellValue::String(format!("{:04}-{:02}-{:02}", eff_y, m, d))
            } else {
                let precision = col_schema.and_then(|c| c.datetime_precision).unwrap_or(0);
                let clamped_us = (*us).min(999_999);
                let base = format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    eff_y, m, d, hh, mm, ss
                );
                if clamped_us > 0 || precision > 0 {
                    let full = format!("{:06}", clamped_us);
                    if precision > 0 {
                        let p = (precision as usize).clamp(1, 6);
                        CellValue::String(format!("{}.{}", base, &full[..p]))
                    } else {
                        CellValue::String(format!("{}.{}", base, full))
                    }
                } else {
                    CellValue::String(base)
                }
            }
        }
        Some(Value::Time(neg, days, hh, mm, ss, us)) => {
            let total_h = (*days as u64) * 24 + (*hh as u64);
            let sign = if *neg { "-" } else { "" };
            let clamped_us = (*us).min(999_999);
            if clamped_us == 0 {
                CellValue::String(format!("{}{:02}:{:02}:{:02}", sign, total_h, mm, ss))
            } else {
                let raw_frac = format!("{:06}", clamped_us);
                let trimmed_frac = raw_frac.trim_end_matches('0');
                CellValue::String(format!(
                    "{}{:02}:{:02}:{:02}.{}",
                    sign, total_h, mm, ss, trimmed_frac
                ))
            }
        }
    }
}

/// Collects UNIQUE index column lists from `information_schema.statistics` rows, excluding
/// any index that contains a `NULL`/empty `column_name` (MySQL 8.0 functional UNIQUE index)
/// in its entirety so a non-unique column prefix is NEVER mistaken for a unique key (CORE-P0-9).
pub(crate) fn collect_valid_unique_keys(rows: &[(String, Option<String>)]) -> Vec<Vec<String>> {
    let mut uk_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut invalid_uk_names: HashSet<String> = HashSet::new();
    for (idx_raw, col_opt) in rows {
        let idx = idx_raw.trim();
        if idx.is_empty() {
            continue;
        }
        let idx_key = idx.to_ascii_lowercase();
        let col_name = col_opt.as_deref().map(str::trim).unwrap_or("");
        if col_name.is_empty() {
            invalid_uk_names.insert(idx_key);
            continue;
        }
        if !invalid_uk_names.contains(&idx_key) {
            uk_map.entry(idx.to_string()).or_default().push(col_name.to_string());
        }
    }
    uk_map
        .into_iter()
        .filter(|(idx, cols)| !invalid_uk_names.contains(&idx.to_ascii_lowercase()) && !cols.is_empty())
        .map(|(_, cols)| cols)
        .collect()
}

/// Filters out UNIQUE index definitions that reference columns absent from `columns`
/// (such as `VIRTUAL GENERATED` columns excluded from schema introspection).
pub(crate) fn filter_unique_keys_by_columns(
    unique_keys: Vec<Vec<String>>,
    columns: &[ColumnSchema],
) -> Vec<Vec<String>> {
    unique_keys
        .into_iter()
        .filter(|uk| {
            !uk.is_empty()
                && uk.iter().all(|k| {
                    columns
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(k) && !c.is_virtual_generated)
                })
        })
        .collect()
}

/// Returns true ONLY for true generated columns (`VIRTUAL GENERATED` / `STORED GENERATED` /
/// MariaDB `PERSISTENT GENERATED`), never for MySQL 8 `DEFAULT_GENERATED` expression defaults.
pub fn is_mysql_generated_extra(extra: &str) -> bool {
    let u = extra.to_ascii_uppercase();
    u.contains("VIRTUAL GENERATED")
        || u.contains("STORED GENERATED")
        || u.contains("PERSISTENT GENERATED")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binlog_backlog_same_and_multi_file() {
        let logs = vec![
            BinaryLogFile { name: "mysql-bin.000010".into(), file_size: 100_000 },
            BinaryLogFile { name: "mysql-bin.000011".into(), file_size: 250_000 },
            BinaryLogFile { name: "mysql-bin.000012".into(), file_size: 80_000 },
        ];
        // Same file
        let cur = BinlogPosition { file: "mysql-bin.000012".into(), pos: 20_000, gtid_set: None };
        let mst = BinlogPosition { file: "mysql-bin.000012".into(), pos: 80_000, gtid_set: None };
        assert_eq!(compute_binlog_backlog_bytes(&cur, &mst, &[]), Some(60_000));

        // Across 3 files: (100_000 - 40_000) + 250_000 + 80_000 = 390_000
        let cur2 = BinlogPosition { file: "mysql-bin.000010".into(), pos: 40_000, gtid_set: None };
        assert_eq!(compute_binlog_backlog_bytes(&cur2, &mst, &logs), Some(390_000));

        // Purged / unknown file returns None
        let cur3 = BinlogPosition { file: "mysql-bin.000001".into(), pos: 4, gtid_set: None };
        assert_eq!(compute_binlog_backlog_bytes(&cur3, &mst, &logs), None);
    }

    #[test]
    fn splits_sql_statements_preserving_quoted_semicolons_and_sanitizes_text_zero_dates() {
        let stmts = split_sql_statements(
            "-- header; comment\nUPDATE cfg SET v = 'a;b' WHERE id = 1; /* block; */ INSERT INTO t VALUES (\"c;d\");",
        );
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("'a;b'"));
        assert!(stmts[1].contains("\"c;d\""));

        // Nullable non-PK zero-dates -> CellValue::Null (WeData convertToNull behavior)
        let date_col_null = ColumnSchema::from_raw_type("d", "date");
        let dt_col_null = ColumnSchema::from_raw_type("dt", "datetime");
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"0000-00-00".to_vec())), Some(&date_col_null)),
            CellValue::Null
        );
        assert_eq!(
            mysql_value_to_cell(
                Some(&Value::Bytes(b"2020-00-00 00:00:00".to_vec())),
                Some(&dt_col_null)
            ),
            CellValue::Null
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Date(0, 0, 0, 0, 0, 0, 0)), Some(&dt_col_null)),
            CellValue::Null
        );

        // NOT NULL or PK zero-dates -> 1970-01-01 fallback so Doris accepts the row
        let mut date_col_nn = ColumnSchema::from_raw_type("d", "date");
        date_col_nn.nullable = false;
        let mut dt_col_pk = ColumnSchema::from_raw_type("dt", "datetime");
        dt_col_pk.is_primary_key = true;
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"0000-00-00".to_vec())), Some(&date_col_nn)),
            CellValue::String("1970-01-01".into())
        );
        assert_eq!(
            mysql_value_to_cell(
                Some(&Value::Bytes(b"2020-00-00 00:00:00".to_vec())),
                Some(&dt_col_pk)
            ),
            CellValue::String("1970-01-01 00:00:00".into())
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Date(0, 0, 0, 0, 0, 0, 0)), Some(&date_col_nn)),
            CellValue::String("1970-01-01".into())
        );

        // TIME normalization aligns text protocol (Value::Bytes) and binary/binlog (Value::Time)
        let time_col = ColumnSchema::from_raw_type("CallDuration", "time(6)");
        assert_eq!(
            mysql_value_to_cell(
                Some(&Value::Bytes(b"00:00:00.000000".to_vec())),
                Some(&time_col)
            ),
            CellValue::String("00:00:00".into())
        );
        assert_eq!(
            mysql_value_to_cell(
                Some(&Value::Bytes(b"00:01:01.560000".to_vec())),
                Some(&time_col)
            ),
            CellValue::String("00:01:01.56".into())
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Time(false, 0, 0, 1, 1, 560_000)), Some(&time_col)),
            CellValue::String("00:01:01.56".into())
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Time(false, 0, 0, 0, 0, 0)), Some(&time_col)),
            CellValue::String("00:00:00".into())
        );
    }

    #[test]
    fn mysql_generated_extra_distinguishes_default_generated_from_true_generated_columns() {
        assert!(!is_mysql_generated_extra("DEFAULT_GENERATED"));
        assert!(!is_mysql_generated_extra("DEFAULT_GENERATED on update CURRENT_TIMESTAMP"));
        assert!(!is_mysql_generated_extra("auto_increment"));
        assert!(is_mysql_generated_extra("VIRTUAL GENERATED"));
        assert!(is_mysql_generated_extra("STORED GENERATED"));
        assert!(is_mysql_generated_extra("stored generated"));
    }

    #[test]
    fn split_sql_preserves_mysql_conditional_and_hint_comments_and_handles_hash_comments() {
        let sql = "# hash; comment\n/*!40101 SET NAMES utf8mb4 */; SELECT /*+ MAX_EXECUTION_TIME(1000) */ 1; /* strip; me */ DELETE FROM t WHERE id=1;";
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[0], "/*!40101 SET NAMES utf8mb4 */");
        assert_eq!(stmts[1], "SELECT /*+ MAX_EXECUTION_TIME(1000) */ 1");
        assert_eq!(stmts[2], "DELETE FROM t WHERE id=1");
    }

    #[test]
    fn mysql_value_to_cell_decodes_text_protocol_types_and_preserves_binary_bytes() {
        let int_col = ColumnSchema::from_raw_type("id", "bigint");
        let uint_col = ColumnSchema::from_raw_type("uid", "bigint unsigned");
        let dec_col = ColumnSchema::from_raw_type("amt", "decimal(18,2)");
        let flt_col = ColumnSchema::from_raw_type("ratio", "double");
        let json_col = ColumnSchema::from_raw_type("ext", "json");
        let bin_col = ColumnSchema::from_raw_type("raw_bin", "varbinary(16)");
        let geo_col = ColumnSchema::from_raw_type("loc", "point");

        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"-42".to_vec())), Some(&int_col)),
            CellValue::Int(-42)
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"18446744073709551615".to_vec())), Some(&uint_col)),
            CellValue::UInt(u64::MAX)
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"123.45".to_vec())), Some(&dec_col)),
            CellValue::Decimal("123.45".into())
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"3.5".to_vec())), Some(&flt_col)),
            CellValue::Float(3.5)
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(br#"{"a":1}"#.to_vec())), Some(&json_col)),
            CellValue::Json(serde_json::json!({"a": 1}))
        );
        // Valid UTF-8 in VARBINARY/GEOMETRY must stay Bytes, never String
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"hello".to_vec())), Some(&bin_col)),
            CellValue::Bytes(b"hello".to_vec())
        );
        assert_eq!(
            mysql_value_to_cell(Some(&Value::Bytes(b"abcd".to_vec())), Some(&geo_col)),
            CellValue::Bytes(b"abcd".to_vec())
        );
    }

    #[test]
    fn filters_out_unique_keys_referencing_virtual_generated_columns() {
        let cols = vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            ColumnSchema::from_raw_type("email", "varchar(128)"),
        ];
        let raw_uks = vec![
            vec!["email".to_string()],
            vec!["email_virtual_hash".to_string()],
            vec!["id".to_string(), "email_virtual_hash".to_string()],
        ];
        let filtered = filter_unique_keys_by_columns(raw_uks, &cols);
        assert_eq!(filtered, vec![vec!["email".to_string()]]);
    }

    #[test]
    fn excludes_entire_mysql8_functional_unique_index_when_any_column_is_null() {
        // Simulate `UNIQUE KEY uk_func (tenant_id, (LOWER(email)))` where seq 1 is `tenant_id`
        // and seq 2 has NULL column_name, plus a normal composite unique key `uk_ok (org_id, code)`.
        let stat_rows = vec![
            ("uk_func".to_string(), Some("tenant_id".to_string())),
            ("uk_func".to_string(), None),
            ("uk_func_first_null".to_string(), None),
            ("uk_func_first_null".to_string(), Some("user_id".to_string())),
            ("uk_func_empty".to_string(), Some(" ".to_string())),
            ("uk_func_empty".to_string(), Some("a".to_string())),
            ("uk_ok".to_string(), Some("org_id".to_string())),
            ("uk_ok".to_string(), Some("code".to_string())),
        ];
        let uks = collect_valid_unique_keys(&stat_rows);
        assert_eq!(uks, vec![vec!["org_id".to_string(), "code".to_string()]]);
    }

    #[test]
    fn resolves_iana_timezone_candidates_with_offset_fallback() {
        let (iana_ny, off_ny) = resolve_mysql_tz_candidates("America/New_York");
        assert_eq!(iana_ny.as_deref(), Some("America/New_York"));
        assert!(off_ny == "-05:00" || off_ny == "-04:00", "offset={}", off_ny);

        let (iana_sh, off_sh) = resolve_mysql_tz_candidates("Asia/Shanghai");
        assert_eq!(iana_sh.as_deref(), Some("Asia/Shanghai"));
        assert_eq!(off_sh, "+08:00");

        let (iana_utc, off_utc) = resolve_mysql_tz_candidates("UTC");
        assert_eq!(iana_utc, None);
        assert_eq!(off_utc, "+00:00");

        let (iana_num, off_num) = resolve_mysql_tz_candidates("-07:00");
        assert_eq!(iana_num, None);
        assert_eq!(off_num, "-07:00");

        let (iana_bad, off_bad) = resolve_mysql_tz_candidates("Not/A_Zone");
        assert_eq!(iana_bad, None);
        assert_eq!(off_bad, "+08:00");
    }

    #[test]
    fn time_adjuster_toggle_controls_two_digit_year_mapping() {
        let year_col = ColumnSchema::from_raw_type("yr", "year");
        let date_col = ColumnSchema::from_raw_type("dt", "date");

        // Enabled (default): 0002 -> 2002, 85 -> 1985, 0 -> 0
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Bytes(b"0002".to_vec())), Some(&year_col), true),
            CellValue::Int(2002)
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Bytes(b"85".to_vec())), Some(&year_col), true),
            CellValue::Int(1985)
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2, 5, 1, 0, 0, 0, 0)), Some(&date_col), true),
            CellValue::String("2002-05-01".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Bytes(b"0002-05-01".to_vec())), Some(&date_col), true),
            CellValue::String("2002-05-01".into())
        );

        // Disabled (`debezium.enable.time.adjuster=false`): preserve raw database year
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Bytes(b"0002".to_vec())), Some(&year_col), false),
            CellValue::Int(2)
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2, 5, 1, 0, 0, 0, 0)), Some(&date_col), false),
            CellValue::String("0002-05-01".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Bytes(b"0002-05-01".to_vec())), Some(&date_col), false),
            CellValue::String("0002-05-01".into())
        );
    }

    #[test]
    fn datetime_precision_sql_mode_escaping_and_virtual_generated_unique_keys() {
        // M-10: Value::Date honors datetime_precision (1..=6) matching binlog TIMESTAMP formatting
        let dt3 = ColumnSchema::from_raw_type("ts3", "datetime(3)");
        let dt6 = ColumnSchema::from_raw_type("ts6", "datetime(6)");
        let dt0 = ColumnSchema::from_raw_type("ts0", "datetime");
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2026, 5, 1, 12, 34, 56, 123_000)), Some(&dt3), true),
            CellValue::String("2026-05-01 12:34:56.123".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2026, 5, 1, 12, 34, 56, 0)), Some(&dt3), true),
            CellValue::String("2026-05-01 12:34:56.000".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2026, 5, 1, 12, 34, 56, 123_456)), Some(&dt6), true),
            CellValue::String("2026-05-01 12:34:56.123456".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2026, 5, 1, 12, 34, 56, 0)), Some(&dt0), true),
            CellValue::String("2026-05-01 12:34:56".into())
        );
        assert_eq!(
            mysql_value_to_cell_with_opts(Some(&Value::Date(2026, 5, 1, 12, 34, 56, 123_456)), Some(&dt0), true),
            CellValue::String("2026-05-01 12:34:56.123456".into())
        );

        // M-11: build_init_sqls strictly whitelists sql_mode identifiers and drops unsafe values
        let ok_init = MysqlClient::build_init_sqls(
            "Asia/Shanghai",
            Some("STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"),
            None,
            &[],
        );
        assert!(ok_init
            .iter()
            .any(|s| s == "SET SESSION sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'"));

        let init_sqls = MysqlClient::build_init_sqls(
            "UTC",
            Some("STRICT_TRANS_TABLES\\'; DROP TABLE x;\n\0"),
            None,
            &[],
        );
        assert!(
            !init_sqls.iter().any(|s| s.starts_with("SET SESSION sql_mode = ")),
            "unsafe sql_mode must not be emitted into init_sqls: {:?}",
            init_sqls
        );
        assert!(is_mysql_generated_extra("PERSISTENT GENERATED"));
        // Non-ASCII 32-byte GTID UUID must return Err instead of panicking on char boundary slice
        let non_ascii_32b = format!("{}:1-5", "中".repeat(10) + "ab");
        assert_eq!("中".repeat(10).len() + 2, 32);
        assert!(crate::binlog::parse_gtid_set_to_sids(&non_ascii_32b).is_err());

        // M-15: filter_unique_keys_by_columns excludes unique keys containing virtual generated cols
        let mut vcol = ColumnSchema::from_raw_type("email_hash", "varchar(64)");
        vcol.is_generated = true;
        vcol.is_virtual_generated = true;
        let mut scol = ColumnSchema::from_raw_type("code_stored", "varchar(64)");
        scol.is_generated = true;
        scol.is_virtual_generated = false;
        let cols = vec![
            ColumnSchema::from_raw_type("id", "bigint"),
            vcol,
            scol,
        ];
        let filtered = filter_unique_keys_by_columns(
            vec![
                vec!["email_hash".into()],
                vec!["id".into(), "email_hash".into()],
                vec!["code_stored".into()],
            ],
            &cols,
        );
        assert_eq!(filtered, vec![vec!["code_stored".to_string()]]);
    }
}
