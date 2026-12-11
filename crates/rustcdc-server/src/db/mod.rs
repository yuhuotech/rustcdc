pub mod row;

use anyhow::{anyhow, Context, Result};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
    postgres::{PgConnectOptions, PgPoolOptions},
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
    MySqlPool, PgPool, SqlitePool,
};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

pub use row::{DbParam, DbRow};

const SQLITE_MIGRATION_0001: &str = include_str!("../../migrations/sqlite/0001_init.sql");
const POSTGRES_MIGRATION_0001: &str = include_str!("../../migrations/postgres/0001_init.sql");
const MYSQL_MIGRATION_0001: &str = include_str!("../../migrations/mysql/0001_init.sql");
const SQLITE_MIGRATION_0002: &str = include_str!("../../migrations/sqlite/0002_sso_and_acl.sql");
const POSTGRES_MIGRATION_0002: &str = include_str!("../../migrations/postgres/0002_sso_and_acl.sql");
const MYSQL_MIGRATION_0002: &str = include_str!("../../migrations/mysql/0002_sso_and_acl.sql");
const SQLITE_MIGRATION_0003: &str = include_str!("../../migrations/sqlite/0003_enhancements.sql");
const POSTGRES_MIGRATION_0003: &str = include_str!("../../migrations/postgres/0003_enhancements.sql");
const MYSQL_MIGRATION_0003: &str = include_str!("../../migrations/mysql/0003_enhancements.sql");
const SQLITE_MIGRATION_0004: &str = include_str!("../../migrations/sqlite/0004_migration_profiles.sql");
const POSTGRES_MIGRATION_0004: &str = include_str!("../../migrations/postgres/0004_migration_profiles.sql");
const MYSQL_MIGRATION_0004: &str = include_str!("../../migrations/mysql/0004_migration_profiles.sql");

#[derive(Debug, Clone, Copy)]
pub struct MigrationSpec {
    pub version: &'static str,
    pub description: &'static str,
    pub sql: &'static str,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationReport {
    pub dialect: String,
    pub applied_before: Vec<String>,
    pub newly_applied: Vec<String>,
    pub current_version: Option<String>,
    pub total_migrations: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationStatusItem {
    pub version: String,
    pub description: String,
    pub checksum: String,
    pub applied: bool,
    pub applied_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationStatusSummary {
    pub dialect: String,
    pub current_version: Option<String>,
    pub latest_version: Option<String>,
    pub up_to_date: bool,
    pub applied_count: usize,
    pub total_count: usize,
    pub items: Vec<MigrationStatusItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbProbeInfo {
    pub dialect: String,
    pub server_version: String,
    pub is_existing_rustcdc_db: bool,
    pub applied_migrations: Vec<String>,
    pub pending_migrations: Vec<String>,
    pub existing_user_count: i64,
    pub target_schema_version: String,
    pub note: Option<String>,
}

pub fn builtin_migrations_for_dialect(dialect: DbDialect) -> &'static [MigrationSpec] {
    const SQLITE_MIGRATIONS: &[MigrationSpec] = &[
        MigrationSpec {
            version: "0001_init",
            description: "初始化核心元数据表（IAM、数据源、任务、执行节点、告警、审计）",
            sql: SQLITE_MIGRATION_0001,
        },
        MigrationSpec {
            version: "0002_sso_and_acl",
            description: "新增 OIDC/OAuth2 SSO 提供商与资源级细粒度 ACL 权限表",
            sql: SQLITE_MIGRATION_0002,
        },
        MigrationSpec {
            version: "0003_enhancements",
            description: "新增数据源源/目标角色防误配字段与脏数据在线重放状态跟踪字段",
            sql: SQLITE_MIGRATION_0003,
        },
        MigrationSpec {
            version: "0004_migration_profiles",
            description: "新增跨云迁移助手连接配置表（加密存储腾讯云/阿里云只读凭证）",
            sql: SQLITE_MIGRATION_0004,
        },
    ];
    const POSTGRES_MIGRATIONS: &[MigrationSpec] = &[
        MigrationSpec {
            version: "0001_init",
            description: "初始化核心元数据表（IAM、数据源、任务、执行节点、告警、审计）",
            sql: POSTGRES_MIGRATION_0001,
        },
        MigrationSpec {
            version: "0002_sso_and_acl",
            description: "新增 OIDC/OAuth2 SSO 提供商与资源级细粒度 ACL 权限表",
            sql: POSTGRES_MIGRATION_0002,
        },
        MigrationSpec {
            version: "0003_enhancements",
            description: "新增数据源源/目标角色防误配字段与脏数据在线重放状态跟踪字段",
            sql: POSTGRES_MIGRATION_0003,
        },
        MigrationSpec {
            version: "0004_migration_profiles",
            description: "新增跨云迁移助手连接配置表（加密存储腾讯云/阿里云只读凭证）",
            sql: POSTGRES_MIGRATION_0004,
        },
    ];
    const MYSQL_MIGRATIONS: &[MigrationSpec] = &[
        MigrationSpec {
            version: "0001_init",
            description: "初始化核心元数据表（IAM、数据源、任务、执行节点、告警、审计）",
            sql: MYSQL_MIGRATION_0001,
        },
        MigrationSpec {
            version: "0002_sso_and_acl",
            description: "新增 OIDC/OAuth2 SSO 提供商与资源级细粒度 ACL 权限表",
            sql: MYSQL_MIGRATION_0002,
        },
        MigrationSpec {
            version: "0003_enhancements",
            description: "新增数据源源/目标角色防误配字段与脏数据在线重放状态跟踪字段",
            sql: MYSQL_MIGRATION_0003,
        },
        MigrationSpec {
            version: "0004_migration_profiles",
            description: "新增跨云迁移助手连接配置表（加密存储腾讯云/阿里云只读凭证）",
            sql: MYSQL_MIGRATION_0004,
        },
    ];
    match dialect {
        DbDialect::Sqlite => SQLITE_MIGRATIONS,
        DbDialect::Postgres => POSTGRES_MIGRATIONS,
        DbDialect::MySql => MYSQL_MIGRATIONS,
    }
}

pub fn migration_checksum(sql: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(sql.as_bytes());
    let hex_full = hex::encode(hasher.finalize());
    hex_full[..16].to_string()
}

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
        Self::connect_internal(database_url, 20, 15, true).await
    }

    /// Connects with a tight timeout and small pool for installer connectivity checks.
    pub async fn connect_for_probe(database_url: &str) -> Result<Self> {
        Self::connect_internal(database_url, 2, 8, false).await
    }

    async fn connect_internal(
        database_url: &str,
        remote_max_conns: u32,
        acquire_timeout_secs: u64,
        create_sqlite_if_missing: bool,
    ) -> Result<Self> {
        let lower = database_url.trim().to_ascii_lowercase();
        let timeout = std::time::Duration::from_secs(acquire_timeout_secs);
        if lower.starts_with("sqlite:") {
            if create_sqlite_if_missing {
                // Ensure parent directory exists for file-based sqlite URLs
                if let Some(clean) = extract_sqlite_file_path(database_url) {
                    if let Some(parent) = std::path::Path::new(&clean).parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent).with_context(|| {
                                format!("failed to create sqlite parent dir {:?}", parent)
                            })?;
                        }
                    }
                }
            }
            let opts = SqliteConnectOptions::from_str(database_url)?
                .create_if_missing(create_sqlite_if_missing)
                .foreign_keys(true)
                .journal_mode(SqliteJournalMode::Wal)
                .busy_timeout(std::time::Duration::from_secs(10));
            let max_conns = if lower.contains(":memory:") { 1 } else { 8 };
            let pool = SqlitePoolOptions::new()
                .max_connections(max_conns)
                .acquire_timeout(timeout)
                .connect_with(opts)
                .await
                .context("failed to connect sqlite metadata db")?;
            Ok(MetaDb::Sqlite(pool))
        } else if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            let opts = PgConnectOptions::from_str(database_url)?;
            let pool = PgPoolOptions::new()
                .max_connections(remote_max_conns)
                .acquire_timeout(timeout)
                .connect_with(opts)
                .await
                .context("failed to connect postgres metadata db")?;
            Ok(MetaDb::Postgres(pool))
        } else if lower.starts_with("mysql://") {
            let opts = MySqlConnectOptions::from_str(database_url)?;
            let pool = MySqlPoolOptions::new()
                .max_connections(remote_max_conns)
                .acquire_timeout(timeout)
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

    /// Read-only database connectivity & schema state probe used by the visual installation wizard.
    /// Does NOT create new SQLite files or mutate remote schemas until the user completes installation.
    pub async fn probe_url(database_url: &str) -> Result<DbProbeInfo> {
        let lower = database_url.trim().to_ascii_lowercase();
        if lower.starts_with("sqlite:") {
            if let Some(clean_path) = extract_sqlite_file_path(database_url) {
                let p = std::path::Path::new(&clean_path);
                if p.is_dir() {
                    return Err(anyhow!(
                        "SQLite 路径 '{}' 是一个目录，请指定数据库文件路径（例如 ./rustcdc.db）",
                        clean_path
                    ));
                }
                if !p.exists() {
                    // Verify parent directory exists or is creatable without leaving an empty db file behind
                    if let Some(parent) = p.parent() {
                        if !parent.as_os_str().is_empty() && parent.exists() && !parent.is_dir() {
                            return Err(anyhow!(
                                "SQLite 父路径 '{}' 不是目录",
                                parent.display()
                            ));
                        }
                    }
                    let mem = Self::connect("sqlite::memory:").await?;
                    let ver = mem.query_server_version().await?;
                    let specs = builtin_migrations_for_dialect(DbDialect::Sqlite);
                    let pending: Vec<String> = specs.iter().map(|m| m.version.to_string()).collect();
                    let target = pending.last().cloned().unwrap_or_default();
                    return Ok(DbProbeInfo {
                        dialect: DbDialect::Sqlite.as_str().to_string(),
                        server_version: format!("SQLite {}", ver),
                        is_existing_rustcdc_db: false,
                        applied_migrations: vec![],
                        pending_migrations: pending,
                        existing_user_count: 0,
                        target_schema_version: target,
                        note: Some(format!(
                            "目标文件 '{}' 尚未存在，点击完成安装时将自动创建并初始化全部表结构。",
                            clean_path
                        )),
                    });
                }
            }
        }

        let db = Self::connect_for_probe(database_url).await?;
        db.probe_info().await
    }

    pub async fn probe_info(&self) -> Result<DbProbeInfo> {
        let server_version = self.query_server_version().await?;
        let dialect = self.dialect();
        let specs = builtin_migrations_for_dialect(dialect);
        let target_schema_version = specs
            .last()
            .map(|m| m.version.to_string())
            .unwrap_or_default();

        let has_migrations_tbl = self.table_exists("schema_migrations").await?;
        let applied_migrations: Vec<String> = if has_migrations_tbl {
            self.fetch_all(
                "SELECT version FROM schema_migrations ORDER BY version ASC",
                vec![],
            )
            .await?
            .into_iter()
            .filter_map(|r| r.get_str("version").ok())
            .collect()
        } else {
            vec![]
        };

        let applied_set: HashSet<&str> = applied_migrations.iter().map(String::as_str).collect();
        let pending_migrations: Vec<String> = specs
            .iter()
            .filter(|m| !applied_set.contains(m.version))
            .map(|m| m.version.to_string())
            .collect();

        let has_users_tbl = self.table_exists("users").await?;
        let existing_user_count = if has_users_tbl {
            self.fetch_count("SELECT COUNT(*) AS cnt FROM users", vec![])
                .await
                .unwrap_or(0)
        } else {
            0
        };

        let is_existing_rustcdc_db = has_migrations_tbl || has_users_tbl;
        let note = if is_existing_rustcdc_db {
            if pending_migrations.is_empty() {
                Some(format!(
                    "检测到已有 RustCDC 元数据库（当前版本 {}，已有 {} 个用户），结构已是最新，将直接复用数据。",
                    applied_migrations.last().map(String::as_str).unwrap_or("unknown"),
                    existing_user_count
                ))
            } else {
                Some(format!(
                    "检测到已有 RustCDC 元数据库（已应用 {} 个迁移，已有 {} 个用户），安装时将自动执行 {} 个增量迁移升级并保留原数据。",
                    applied_migrations.len(),
                    existing_user_count,
                    pending_migrations.len()
                ))
            }
        } else {
            Some(format!(
                "检测到全新数据库，安装时将自动执行 {} 个初始化迁移脚本并建表。",
                pending_migrations.len()
            ))
        };

        Ok(DbProbeInfo {
            dialect: dialect.as_str().to_string(),
            server_version: match dialect {
                DbDialect::Sqlite => format!("SQLite {}", server_version),
                _ => server_version,
            },
            is_existing_rustcdc_db,
            applied_migrations,
            pending_migrations,
            existing_user_count,
            target_schema_version,
            note,
        })
    }

    async fn query_server_version(&self) -> Result<String> {
        let sql = match self {
            MetaDb::Sqlite(_) => "SELECT sqlite_version() AS ver",
            MetaDb::Postgres(_) => "SELECT version() AS ver",
            MetaDb::MySql(_) => "SELECT VERSION() AS ver",
        };
        let row = self
            .fetch_optional(sql, vec![])
            .await?
            .ok_or_else(|| anyhow!("failed to query database version"))?;
        row.get_str("ver")
    }

    pub async fn table_exists(&self, table_name: &str) -> Result<bool> {
        let sql = match self {
            MetaDb::Sqlite(_) => {
                "SELECT name AS tbl FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1"
            }
            MetaDb::Postgres(_) => {
                "SELECT table_name AS tbl FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = ? LIMIT 1"
            }
            MetaDb::MySql(_) => {
                "SELECT table_name AS tbl FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ? LIMIT 1"
            }
        };
        Ok(self
            .fetch_optional(sql, vec![table_name.into()])
            .await?
            .is_some())
    }

    async fn ensure_migrations_table(&self) -> Result<()> {
        let ddl = match self {
            MetaDb::Sqlite(_) | MetaDb::Postgres(_) => {
                "CREATE TABLE IF NOT EXISTS schema_migrations (version VARCHAR(64) PRIMARY KEY, applied_at VARCHAR(32) NOT NULL)"
            }
            MetaDb::MySql(_) => {
                "CREATE TABLE IF NOT EXISTS schema_migrations (version VARCHAR(64) PRIMARY KEY, applied_at VARCHAR(32) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            }
        };
        self.execute_raw(ddl).await
    }

    /// Runs built-in dialect migrations incrementally: already-applied versions recorded in
    /// `schema_migrations` are skipped so future version upgrades (including non-idempotent
    /// `ALTER TABLE` statements) execute automatically and safely on startup.
    pub async fn run_migrations(&self) -> Result<MigrationReport> {
        let specs = builtin_migrations_for_dialect(self.dialect());
        let report = self.run_migration_specs(specs).await?;
        if report.newly_applied.is_empty() {
            tracing::info!(
                "Metadata DB schema is up to date (dialect={}, version={}, total={})",
                report.dialect,
                report.current_version.as_deref().unwrap_or("none"),
                report.total_migrations
            );
        } else {
            tracing::info!(
                "Metadata DB auto-migration applied {:?} (dialect={}, current_version={})",
                report.newly_applied,
                report.dialect,
                report.current_version.as_deref().unwrap_or("none")
            );
        }
        Ok(report)
    }

    pub async fn run_migration_specs(&self, specs: &[MigrationSpec]) -> Result<MigrationReport> {
        const PG_MIGRATION_LOCK_KEY: i64 = 0x7275_7374_6364_6301;
        const MYSQL_MIGRATION_LOCK_NAME: &str = "rustcdc_schema_migrations";

        match self {
            MetaDb::Sqlite(_) => {
                static SQLITE_MIGRATION_LOCK: tokio::sync::Mutex<()> =
                    tokio::sync::Mutex::const_new(());
                let _guard = SQLITE_MIGRATION_LOCK.lock().await;
                self.run_migration_specs_unlocked(specs).await
            }
            MetaDb::Postgres(pool) => {
                let mut lock_conn = pool
                    .acquire()
                    .await
                    .context("failed to acquire postgres connection for migration advisory lock")?;
                sqlx::query("SELECT pg_advisory_lock($1)")
                    .bind(PG_MIGRATION_LOCK_KEY)
                    .execute(&mut *lock_conn)
                    .await
                    .context("failed to acquire postgres migration advisory lock")?;
                let res = self.run_migration_specs_unlocked(specs).await;
                let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(PG_MIGRATION_LOCK_KEY)
                    .execute(&mut *lock_conn)
                    .await;
                res
            }
            MetaDb::MySql(pool) => {
                let mut lock_conn = pool
                    .acquire()
                    .await
                    .context("failed to acquire mysql connection for migration advisory lock")?;
                let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 60)")
                    .bind(MYSQL_MIGRATION_LOCK_NAME)
                    .fetch_one(&mut *lock_conn)
                    .await
                    .context("failed to acquire mysql migration advisory lock")?;
                if acquired != Some(1) {
                    return Err(anyhow!(
                        "timed out waiting for MySQL migration advisory lock '{}'",
                        MYSQL_MIGRATION_LOCK_NAME
                    ));
                }
                let res = self.run_migration_specs_unlocked(specs).await;
                let _ = sqlx::query("SELECT RELEASE_LOCK(?)")
                    .bind(MYSQL_MIGRATION_LOCK_NAME)
                    .execute(&mut *lock_conn)
                    .await;
                res
            }
        }
    }

    async fn run_migration_specs_unlocked(&self, specs: &[MigrationSpec]) -> Result<MigrationReport> {
        self.ensure_migrations_table().await?;

        let existing_rows = self
            .fetch_all(
                "SELECT version FROM schema_migrations ORDER BY version ASC",
                vec![],
            )
            .await?;
        let applied_before: Vec<String> = existing_rows
            .into_iter()
            .filter_map(|r| r.get_str("version").ok())
            .collect();
        let mut applied_set: HashSet<String> = applied_before.iter().cloned().collect();
        let mut newly_applied = Vec::new();

        for spec in specs {
            if applied_set.contains(spec.version) {
                tracing::debug!(
                    "Skipping already-applied migration {} (dialect={})",
                    spec.version,
                    self.dialect().as_str()
                );
                continue;
            }
            let stmts = split_sql_statements(spec.sql);
            for (idx, stmt) in stmts.iter().enumerate() {
                self.execute_raw(stmt).await.with_context(|| {
                    format!(
                        "migration {} (statement #{}) failed on {}: {}",
                        spec.version,
                        idx + 1,
                        self.dialect().as_str(),
                        stmt.chars().take(140).collect::<String>()
                    )
                })?;
            }
            let record_res = self
                .execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                    vec![spec.version.into(), now_iso().into()],
                )
                .await;
            if let Err(err) = record_res {
                // Handle benign concurrent startup race if another instance just recorded this version
                let msg = err.to_string();
                let is_dup = msg.contains("UNIQUE constraint")
                    || msg.contains("duplicate key")
                    || msg.contains("Duplicate entry");
                if !is_dup {
                    return Err(err);
                }
            }
            applied_set.insert(spec.version.to_string());
            newly_applied.push(spec.version.to_string());
        }

        let mut all_versions: Vec<String> = applied_set.into_iter().collect();
        all_versions.sort();
        let current_version = all_versions.last().cloned();

        Ok(MigrationReport {
            dialect: self.dialect().as_str().to_string(),
            applied_before,
            newly_applied,
            current_version,
            total_migrations: specs.len(),
        })
    }

    pub async fn list_migrations(&self) -> Result<MigrationStatusSummary> {
        let dialect = self.dialect();
        let specs = builtin_migrations_for_dialect(dialect);
        let rows = if self.table_exists("schema_migrations").await? {
            self.fetch_all(
                "SELECT version, applied_at FROM schema_migrations ORDER BY version ASC",
                vec![],
            )
            .await?
        } else {
            vec![]
        };

        let mut applied_map: HashMap<String, String> = HashMap::new();
        let mut applied_versions: Vec<String> = Vec::new();
        for r in rows {
            if let (Ok(v), Ok(at)) = (r.get_str("version"), r.get_str("applied_at")) {
                applied_versions.push(v.clone());
                applied_map.insert(v, at);
            }
        }
        applied_versions.sort();

        let mut items = Vec::with_capacity(specs.len());
        let mut applied_count = 0usize;
        for spec in specs {
            let applied_at = applied_map.remove(spec.version);
            let applied = applied_at.is_some();
            if applied {
                applied_count += 1;
            }
            items.push(MigrationStatusItem {
                version: spec.version.to_string(),
                description: spec.description.to_string(),
                checksum: migration_checksum(spec.sql),
                applied,
                applied_at,
            });
        }
        // Include any extra future versions present in DB (e.g., during rolling upgrade)
        let mut extras: Vec<(String, String)> = applied_map.into_iter().collect();
        extras.sort_by(|a, b| a.0.cmp(&b.0));
        for (version, applied_at) in extras {
            applied_count += 1;
            items.push(MigrationStatusItem {
                version,
                description: "外部或更高版本应用的数据库迁移".to_string(),
                checksum: "-".to_string(),
                applied: true,
                applied_at: Some(applied_at),
            });
        }

        let current_version = applied_versions.last().cloned();
        let latest_version = specs.last().map(|s| s.version.to_string());
        let up_to_date = specs.iter().all(|s| {
            items
                .iter()
                .any(|item| item.version == s.version && item.applied)
        });

        Ok(MigrationStatusSummary {
            dialect: dialect.as_str().to_string(),
            current_version,
            latest_version,
            up_to_date,
            applied_count,
            total_count: specs.len(),
            items,
        })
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

    /// Executes a batch of parameterized write statements atomically inside a single transaction.
    pub async fn execute_batch_in_tx(&self, statements: Vec<(String, Vec<DbParam>)>) -> Result<()> {
        if statements.is_empty() {
            return Ok(());
        }
        match self {
            MetaDb::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                for (sql, params) in statements {
                    let mut q = sqlx::query(&sql);
                    for p in params {
                        q = bind_sqlite(q, p);
                    }
                    q.execute(&mut *tx).await?;
                }
                tx.commit().await?;
            }
            MetaDb::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                for (sql, params) in statements {
                    let pg_sql = rewrite_placeholders_for_postgres(&sql);
                    let mut q = sqlx::query(&pg_sql);
                    for p in params {
                        q = bind_postgres(q, p);
                    }
                    q.execute(&mut *tx).await?;
                }
                tx.commit().await?;
            }
            MetaDb::MySql(pool) => {
                let mut tx = pool.begin().await?;
                for (sql, params) in statements {
                    let mut q = sqlx::query(&sql);
                    for p in params {
                        q = bind_mysql(q, p);
                    }
                    q.execute(&mut *tx).await?;
                }
                tx.commit().await?;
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
    for line in script.lines() {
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

fn extract_sqlite_file_path(database_url: &str) -> Option<String> {
    let raw_path = database_url
        .strip_prefix("sqlite://")
        .or_else(|| database_url.strip_prefix("sqlite:"))?;
    let clean = raw_path.split('?').next().unwrap_or("").trim();
    if clean.is_empty() || clean == ":memory:" {
        None
    } else {
        Some(clean.to_string())
    }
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
        let sq = extract_tables(&format!(
            "{}\n{}\n{}",
            SQLITE_MIGRATION_0001, SQLITE_MIGRATION_0002, SQLITE_MIGRATION_0004
        ));
        let pg = extract_tables(&format!(
            "{}\n{}\n{}",
            POSTGRES_MIGRATION_0001, POSTGRES_MIGRATION_0002, POSTGRES_MIGRATION_0004
        ));
        let my = extract_tables(&format!(
            "{}\n{}\n{}",
            MYSQL_MIGRATION_0001, MYSQL_MIGRATION_0002, MYSQL_MIGRATION_0004
        ));
        assert!(sq.len() >= 29);
        assert_eq!(sq, pg, "SQLite and PostgreSQL table sets must match 100%");
        assert_eq!(sq, my, "SQLite and MySQL 8.0 table sets must match 100%");
    }

    #[tokio::test]
    async fn sqlite_migration_and_leader_lease_work() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        let r1 = db.run_migrations().await.unwrap();
        assert_eq!(
            r1.newly_applied,
            vec![
                "0001_init",
                "0002_sso_and_acl",
                "0003_enhancements",
                "0004_migration_profiles"
            ]
        );
        assert!(r1.applied_before.is_empty());

        // Second run skips already-applied versions
        let r2 = db.run_migrations().await.unwrap();
        assert!(r2.newly_applied.is_empty());
        assert_eq!(
            r2.applied_before,
            vec![
                "0001_init",
                "0002_sso_and_acl",
                "0003_enhancements",
                "0004_migration_profiles"
            ]
        );
        assert_eq!(r2.current_version.as_deref(), Some("0004_migration_profiles"));

        assert!(db.try_acquire_leader_lease("scheduler", "node-a", 30).await.unwrap());
        assert!(!db.try_acquire_leader_lease("scheduler", "node-b", 30).await.unwrap());
        // Renew by same owner succeeds
        assert!(db.try_acquire_leader_lease("scheduler", "node-a", 30).await.unwrap());
    }

    #[tokio::test]
    async fn incremental_upgrade_migration_skips_applied_non_idempotent_alter() {
        let db = MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();

        // Simulate a future release adding a non-idempotent ALTER TABLE migration
        let mut upgraded: Vec<MigrationSpec> =
            builtin_migrations_for_dialect(DbDialect::Sqlite).to_vec();
        upgraded.push(MigrationSpec {
            version: "0005_test_upgrade_col",
            description: "模拟未来版本新增字段",
            sql: "ALTER TABLE users ADD COLUMN upgrade_marker VARCHAR(32) DEFAULT 'ok';",
        });

        let first_upgrade = db.run_migration_specs(&upgraded).await.unwrap();
        assert_eq!(first_upgrade.newly_applied, vec!["0005_test_upgrade_col"]);
        assert_eq!(
            first_upgrade.current_version.as_deref(),
            Some("0005_test_upgrade_col")
        );

        // Re-running after restart must skip 0005 and NOT fail on duplicate ALTER TABLE column
        let second_boot = db.run_migration_specs(&upgraded).await.unwrap();
        assert!(second_boot.newly_applied.is_empty());
        assert_eq!(
            second_boot.current_version.as_deref(),
            Some("0005_test_upgrade_col")
        );

        let summary = db.list_migrations().await.unwrap();
        assert!(summary.up_to_date);
        assert_eq!(summary.applied_count, 5);
    }

    #[tokio::test]
    async fn probe_url_does_not_create_stray_sqlite_file() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "rustcdc-probe-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let db_file = tmp_dir.join("never-created-during-probe.db");
        let url = format!("sqlite://{}?mode=rwc", db_file.display());
        let info = MetaDb::probe_url(&url).await.unwrap();
        assert_eq!(info.dialect, "sqlite");
        assert!(!info.is_existing_rustcdc_db);
        assert_eq!(info.pending_migrations.len(), 4);
        assert!(!db_file.exists(), "probe_url must not leave a stray sqlite file behind");
    }

    #[tokio::test]
    async fn concurrent_migrations_serialize_cleanly() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "rustcdc-mig-lock-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let db_file = tmp_dir.join("concurrent.db");
        let url = format!("sqlite://{}?mode=rwc", db_file.display());
        let db1 = MetaDb::connect(&url).await.unwrap();
        let db2 = MetaDb::connect(&url).await.unwrap();

        let (r1, r2) = tokio::join!(db1.run_migrations(), db2.run_migrations());
        let r1 = r1.unwrap();
        let r2 = r2.unwrap();
        assert_eq!(r1.newly_applied.len() + r2.newly_applied.len(), 4);
        assert_eq!(r1.current_version.as_deref(), Some("0004_migration_profiles"));
        assert_eq!(r2.current_version.as_deref(), Some("0004_migration_profiles"));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
