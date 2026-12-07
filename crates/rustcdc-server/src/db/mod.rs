pub mod row;

use anyhow::{anyhow, Context, Result};
use chrono::{Duration, Utc};
use sqlx::{
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
    postgres::{PgConnectOptions, PgPoolOptions},
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
    MySqlPool, PgPool, SqlitePool,
};
use std::str::FromStr;

pub use row::{DbParam, DbRow};

const SQLITE_MIGRATION_0001: &str = include_str!("../../migrations/sqlite/0001_init.sql");
const POSTGRES_MIGRATION_0001: &str = include_str!("../../migrations/postgres/0001_init.sql");
const MYSQL_MIGRATION_0001: &str = include_str!("../../migrations/mysql/0001_init.sql");
const SQLITE_MIGRATION_0002: &str = include_str!("../../migrations/sqlite/0002_sso_and_acl.sql");
const POSTGRES_MIGRATION_0002: &str = include_str!("../../migrations/postgres/0002_sso_and_acl.sql");
const MYSQL_MIGRATION_0002: &str = include_str!("../../migrations/mysql/0002_sso_and_acl.sql");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbDialect {
    Sqlite,
    Postgres,
    MySql,
}

impl DbDialect {
    pub fn as_str(&self) -> &'static str {
        match self {
            DbDialect::Sqlite => "sqlite",
            DbDialect::Postgres => "postgres",
            DbDialect::MySql => "mysql",
        }
    }
}

#[derive(Clone)]
pub enum MetaDb {
    Sqlite(SqlitePool),
    Postgres(PgPool),
    MySql(MySqlPool),
}

pub fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn iso_after_secs(secs: i64) -> String {
    (Utc::now() + Duration::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn iso_before_secs(secs: i64) -> String {
    (Utc::now() - Duration::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

impl MetaDb {
    pub fn dialect(&self) -> DbDialect {
        match self {
            MetaDb::Sqlite(_) => DbDialect::Sqlite,
            MetaDb::Postgres(_) => DbDialect::Postgres,
            MetaDb::MySql(_) => DbDialect::MySql,
        }
    }

    /// Connects to SQLite, PostgreSQL, or MySQL 8.0 based on the database URL scheme.
    pub async fn connect(database_url: &str) -> Result<Self> {
        let lower = database_url.trim().to_ascii_lowercase();
        if lower.starts_with("sqlite:") {
            // Ensure parent directory exists for file-based sqlite URLs
            if let Some(raw_path) = database_url
                .strip_prefix("sqlite://")
                .or_else(|| database_url.strip_prefix("sqlite:"))
            {
                let clean = raw_path.split('?').next().unwrap_or("");
                if !clean.is_empty() && clean != ":memory:" {
                    if let Some(parent) = std::path::Path::new(clean).parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent).with_context(|| {
                                format!("failed to create sqlite parent dir {:?}", parent)
                            })?;
                        }
                    }
                }
            }
            let opts = SqliteConnectOptions::from_str(database_url)?
                .create_if_missing(true)
                .foreign_keys(true)
                .journal_mode(SqliteJournalMode::Wal)
                .busy_timeout(std::time::Duration::from_secs(10));
            let max_conns = if lower.contains(":memory:") { 1 } else { 8 };
            let pool = SqlitePoolOptions::new()
                .max_connections(max_conns)
                .connect_with(opts)
                .await
                .context("failed to connect sqlite metadata db")?;
            Ok(MetaDb::Sqlite(pool))
        } else if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            let opts = PgConnectOptions::from_str(database_url)?;
            let pool = PgPoolOptions::new()
                .max_connections(20)
                .connect_with(opts)
                .await
                .context("failed to connect postgres metadata db")?;
            Ok(MetaDb::Postgres(pool))
        } else if lower.starts_with("mysql://") {
            let opts = MySqlConnectOptions::from_str(database_url)?;
            let pool = MySqlPoolOptions::new()
                .max_connections(20)
                .connect_with(opts)
                .await
                .context("failed to connect mysql metadata db")?;
            Ok(MetaDb::MySql(pool))
        } else {
            Err(anyhow!(
                "unsupported metadata DB URL scheme (expected sqlite://, postgres://, or mysql://)"
            ))
        }
    }

    pub async fn run_migrations(&self) -> Result<()> {
        let scripts: [(&str, &str); 2] = match self {
            MetaDb::Sqlite(_) => [
                ("0001_init", SQLITE_MIGRATION_0001),
                ("0002_sso_and_acl", SQLITE_MIGRATION_0002),
            ],
            MetaDb::Postgres(_) => [
                ("0001_init", POSTGRES_MIGRATION_0001),
                ("0002_sso_and_acl", POSTGRES_MIGRATION_0002),
            ],
            MetaDb::MySql(_) => [
                ("0001_init", MYSQL_MIGRATION_0001),
                ("0002_sso_and_acl", MYSQL_MIGRATION_0002),
            ],
        };
        for (version, script) in scripts {
            let stmts = split_sql_statements(script);
            for stmt in stmts {
                self.execute_raw(&stmt).await.with_context(|| {
                    format!(
                        "migration {} failed on {} statement: {}",
                        version,
                        self.dialect().as_str(),
                        &stmt[..stmt.len().min(120)]
                    )
                })?;
            }
            let existing = self
                .fetch_optional(
                    "SELECT version FROM schema_migrations WHERE version = ?",
                    vec![version.into()],
                )
                .await?;
            if existing.is_none() {
                self.execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                    vec![version.into(), now_iso().into()],
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn execute_raw(&self, sql: &str) -> Result<()> {
        match self {
            MetaDb::Sqlite(p) => {
                sqlx::query(sql).execute(p).await?;
            }
            MetaDb::Postgres(p) => {
                sqlx::query(sql).execute(p).await?;
            }
            MetaDb::MySql(p) => {
                sqlx::query(sql).execute(p).await?;
            }
        }
        Ok(())
    }

    pub async fn execute(&self, sql: &str, params: Vec<DbParam>) -> Result<u64> {
        match self {
            MetaDb::Sqlite(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_sqlite(q, p);
                }
                let res = q.execute(pool).await?;
                Ok(res.rows_affected())
            }
            MetaDb::Postgres(pool) => {
                let pg_sql = rewrite_placeholders_for_postgres(sql);
                let mut q = sqlx::query(&pg_sql);
                for p in params {
                    q = bind_postgres(q, p);
                }
                let res = q.execute(pool).await?;
                Ok(res.rows_affected())
            }
            MetaDb::MySql(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_mysql(q, p);
                }
                let res = q.execute(pool).await?;
                Ok(res.rows_affected())
            }
        }
    }

    pub async fn insert_returning_id(&self, sql: &str, params: Vec<DbParam>) -> Result<i64> {
        match self {
            MetaDb::Sqlite(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_sqlite(q, p);
                }
                let res = q.execute(pool).await?;
                Ok(res.last_insert_rowid())
            }
            MetaDb::Postgres(pool) => {
                let trimmed = sql.trim_end().trim_end_matches(';');
                let pg_sql = if trimmed.to_ascii_uppercase().contains("RETURNING") {
                    rewrite_placeholders_for_postgres(trimmed)
                } else {
                    format!("{} RETURNING id", rewrite_placeholders_for_postgres(trimmed))
                };
                let mut q = sqlx::query(&pg_sql);
                for p in params {
                    q = bind_postgres(q, p);
                }
                let row = q.fetch_one(pool).await?;
                DbRow::Postgres(row).get_i64("id")
            }
            MetaDb::MySql(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_mysql(q, p);
                }
                let res = q.execute(pool).await?;
                Ok(res.last_insert_id() as i64)
            }
        }
    }

    pub async fn fetch_all(&self, sql: &str, params: Vec<DbParam>) -> Result<Vec<DbRow>> {
        match self {
            MetaDb::Sqlite(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_sqlite(q, p);
                }
                let rows = q.fetch_all(pool).await?;
                Ok(rows.into_iter().map(DbRow::Sqlite).collect())
            }
            MetaDb::Postgres(pool) => {
                let pg_sql = rewrite_placeholders_for_postgres(sql);
                let mut q = sqlx::query(&pg_sql);
                for p in params {
                    q = bind_postgres(q, p);
                }
                let rows = q.fetch_all(pool).await?;
                Ok(rows.into_iter().map(DbRow::Postgres).collect())
            }
            MetaDb::MySql(pool) => {
                let mut q = sqlx::query(sql);
                for p in params {
                    q = bind_mysql(q, p);
                }
                let rows = q.fetch_all(pool).await?;
                Ok(rows.into_iter().map(DbRow::MySql).collect())
            }
        }
    }

    pub async fn fetch_optional(&self, sql: &str, params: Vec<DbParam>) -> Result<Option<DbRow>> {
        let mut rows = self.fetch_all(sql, params).await?;
        Ok(if rows.is_empty() {
            None
        } else {
            Some(rows.remove(0))
        })
    }

    pub async fn fetch_count(&self, sql: &str, params: Vec<DbParam>) -> Result<i64> {
        let row = self
            .fetch_optional(sql, params)
            .await?
            .ok_or_else(|| anyhow!("count query returned no rows"))?;
        row.get_i64("cnt")
    }

    /// Cross-database (SQLite / PostgreSQL / MySQL 8.0) leader election lease acquisition/renewal.
    pub async fn try_acquire_leader_lease(
        &self,
        lease_key: &str,
        owner_id: &str,
        ttl_secs: i64,
    ) -> Result<bool> {
        let now = now_iso();
        let expires = iso_after_secs(ttl_secs.max(10));

        // 1. Try atomic update if we already hold it OR it has expired
        let updated = self
            .execute(
                "UPDATE leader_leases SET owner_id = ?, expires_at = ?, updated_at = ? \
                 WHERE lease_key = ? AND (owner_id = ? OR expires_at < ?)",
                vec![
                    owner_id.into(),
                    expires.clone().into(),
                    now.clone().into(),
                    lease_key.into(),
                    owner_id.into(),
                    now.clone().into(),
                ],
            )
            .await?;
        if updated > 0 {
            return Ok(true);
        }

        // 2. If row does not exist yet, attempt insert (handle concurrent race gracefully)
        let exists = self
            .fetch_optional(
                "SELECT owner_id, expires_at FROM leader_leases WHERE lease_key = ?",
                vec![lease_key.into()],
            )
            .await?;
        if exists.is_some() {
            return Ok(false);
        }
        match self
            .execute(
                "INSERT INTO leader_leases (lease_key, owner_id, expires_at, updated_at) VALUES (?, ?, ?, ?)",
                vec![lease_key.into(), owner_id.into(), expires.into(), now.into()],
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(_) => Ok(false),
        }
    }
}

fn bind_sqlite<'q>(
    q: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>>,
    p: DbParam,
) -> sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>> {
    match p {
        DbParam::Int(v) => q.bind(v),
        DbParam::Float(v) => q.bind(v),
        DbParam::Text(v) => q.bind(v),
        DbParam::OptInt(v) => q.bind(v),
        DbParam::OptFloat(v) => q.bind(v),
        DbParam::OptText(v) => q.bind(v),
    }
}

fn bind_postgres<'q>(
    q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    p: DbParam,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    match p {
        DbParam::Int(v) => q.bind(v),
        DbParam::Float(v) => q.bind(v),
        DbParam::Text(v) => q.bind(v),
        DbParam::OptInt(v) => q.bind(v),
        DbParam::OptFloat(v) => q.bind(v),
        DbParam::OptText(v) => q.bind(v),
    }
}

fn bind_mysql<'q>(
    q: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    p: DbParam,
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
    match p {
        DbParam::Int(v) => q.bind(v),
        DbParam::Float(v) => q.bind(v),
        DbParam::Text(v) => q.bind(v),
        DbParam::OptInt(v) => q.bind(v),
        DbParam::OptFloat(v) => q.bind(v),
        DbParam::OptText(v) => q.bind(v),
    }
}

/// Rewrites `?` parameter placeholders to PostgreSQL `$1, $2, ...` while ignoring `?` inside string literals.
pub fn rewrite_placeholders_for_postgres(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut in_single = false;
    let mut idx = 1usize;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            out.push(c);
            if in_single && chars.peek() == Some(&'\'') {
                out.push(chars.next().unwrap());
            } else {
                in_single = !in_single;
            }
        } else if c == '?' && !in_single {
            out.push('$');
            out.push_str(&idx.to_string());
            idx += 1;
        } else {
            out.push(c);
        }
    }
    out
}

pub fn split_sql_statements(script: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut lines = script.lines().peekable();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        if !in_single && (trimmed.is_empty() || trimmed.starts_with("--")) {
            continue;
        }
        for c in line.chars() {
            if c == '\'' {
                in_single = !in_single;
                cur.push(c);
            } else if c == ';' && !in_single {
                let s = cur.trim();
                if !s.is_empty() {
                    stmts.push(s.to_string());
                }
                cur.clear();
            } else {
                cur.push(c);
            }
        }
        if !cur.is_empty() {
            cur.push('\n');
        }
    }
    let rem = cur.trim();
    if !rem.is_empty() {
        stmts.push(rem.to_string());
    }
    stmts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_placeholder_rewrite_skips_literals() {
        let sql = "SELECT * FROM users WHERE username = ? AND note = 'what?' AND id > ?";
        assert_eq!(
            rewrite_placeholders_for_postgres(sql),
            "SELECT * FROM users WHERE username = $1 AND note = 'what?' AND id > $2"
        );
    }

    #[test]
    fn three_dialect_migrations_have_symmetric_tables() {
        fn extract_tables(script: &str) -> Vec<String> {
            let mut tables: Vec<String> = split_sql_statements(script)
                .into_iter()
                .filter_map(|s| {
                    let upper = s.to_ascii_uppercase();
                    if upper.starts_with("CREATE TABLE IF NOT EXISTS ") {
                        s.split_whitespace().nth(5).map(|t| t.trim_end_matches('(').to_string())
                    } else {
                        None
                    }
                })
                .collect();
            tables.sort();
            tables
        }
        let sq = extract_tables(&format!("{}\n{}", SQLITE_MIGRATION_0001, SQLITE_MIGRATION_0002));
        let pg = extract_tables(&format!("{}\n{}", POSTGRES_MIGRATION_0001, POSTGRES_MIGRATION_0002));
        let my = extract_tables(&format!("{}\n{}", MYSQL_MIGRATION_0001, MYSQL_MIGRATION_0002));
        assert!(sq.len() >= 28);
        assert_eq!(sq, pg, "SQLite and PostgreSQL table sets must match 100%");
        assert_eq!(sq, my, "SQLite and MySQL 8.0 table sets must match 100%");
    }

    #[tokio::test]
    async fn sqlite_migration_and_leader_lease_work() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        // Idempotent second run
        db.run_migrations().await.unwrap();

        assert!(db.try_acquire_leader_lease("scheduler", "node-a", 30).await.unwrap());
        assert!(!db.try_acquire_leader_lease("scheduler", "node-b", 30).await.unwrap());
        // Renew by same owner succeeds
        assert!(db.try_acquire_leader_lease("scheduler", "node-a", 30).await.unwrap());
    }
}
