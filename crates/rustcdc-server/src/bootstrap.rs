use crate::db::DbDialect;
use anyhow::{anyhow, Context, Result};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const DEFAULT_CONFIG_PATH: &str = "./rustcdc.config.json";
pub const CONFIG_SCHEMA_VERSION: u32 = 1;

/// Persisted runtime bootstrap configuration saved by the visual installation wizard.
/// On subsequent startups/upgrades, RustCDC loads this file and automatically runs
/// any pending metadata database migrations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedConfig {
    #[serde(default = "default_config_version")]
    pub config_version: u32,
    pub database_url: String,
    pub db_dialect: String,
    pub master_key: String,
    pub public_url: String,
    pub wal_dir: String,
    #[serde(default)]
    pub embedded_agent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_token: Option<String>,
    pub installed_at: String,
    pub installed_version: String,
}

fn default_config_version() -> u32 {
    CONFIG_SCHEMA_VERSION
}

/// Generates a cryptographically strong 256-bit (64 hex char) master key.
pub fn generate_master_key() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

/// Loads persisted config if the file exists. Returns `Ok(None)` on first boot.
pub fn load_persisted_config(path: &Path) -> Result<Option<PersistedConfig>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config file {}", path.display()))?;
    let cfg: PersistedConfig = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse config file {}", path.display()))?;
    if cfg.database_url.trim().is_empty() {
        return Err(anyhow!(
            "invalid config file {}: database_url is empty",
            path.display()
        ));
    }
    if cfg.master_key.trim().len() < 16 {
        return Err(anyhow!(
            "invalid config file {}: master_key must be at least 16 characters",
            path.display()
        ));
    }
    Ok(Some(cfg))
}

/// Atomically writes `PersistedConfig` to disk with strict `0600` permissions on Unix.
pub fn save_persisted_config(path: &Path, cfg: &PersistedConfig) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create config parent dir {}", parent.display()))?;
        }
    }
    let payload = serde_json::to_string_pretty(cfg)?;
    let tmp_path = temp_sibling_path(path);

    write_secret_file(&tmp_path, payload.as_bytes())
        .with_context(|| format!("failed to write temporary config {}", tmp_path.display()))?;

    std::fs::rename(&tmp_path, path).with_context(|| {
        let _ = std::fs::remove_file(&tmp_path);
        format!(
            "failed to atomically replace config file {}",
            path.display()
        )
    })?;
    Ok(())
}

fn temp_sibling_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("rustcdc.config.json");
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let tmp_name = format!(".{}.tmp.{}", file_name, &suffix[..8]);
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

fn write_secret_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

/// Database connection payload submitted by the visual installer (supports both form fields and raw URL).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DbConnectionInput {
    /// "form" or "url"
    #[serde(default = "default_connect_mode")]
    pub connect_mode: String,
    /// "sqlite" | "postgres" | "mysql"
    #[serde(default)]
    pub dialect: Option<String>,
    /// Raw DSN when `connect_mode == "url"`
    #[serde(default)]
    pub database_url: Option<String>,
    /// SQLite file path when `connect_mode == "form"` and `dialect == "sqlite"`
    #[serde(default)]
    pub sqlite_path: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub database: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub ssl_mode: Option<String>,
}

fn default_connect_mode() -> String {
    "form".to_string()
}

impl DbConnectionInput {
    /// Validates user inputs and resolves them into a canonical `(database_url, DbDialect)`.
    pub fn resolve(&self) -> Result<(String, DbDialect)> {
        let mode = self.connect_mode.trim().to_ascii_lowercase();
        match mode.as_str() {
            "url" => {
                let raw = self
                    .database_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("请填写数据库连接串 (Database URL)"))?;
                let dialect = detect_dialect_from_url(raw)?;
                if let Some(expected) = self.dialect.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    let exp = parse_dialect(expected)?;
                    if exp != dialect {
                        return Err(anyhow!(
                            "连接串协议 ({}) 与所选数据库类型 ({}) 不一致",
                            dialect.as_str(),
                            exp.as_str()
                        ));
                    }
                }
                Ok((normalize_sqlite_url(raw, dialect), dialect))
            }
            "form" => {
                let dialect_str = self
                    .dialect
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("请选择数据库类型 (sqlite / postgres / mysql)"))?;
                let dialect = parse_dialect(dialect_str)?;
                match dialect {
                    DbDialect::Sqlite => {
                        let path = self
                            .sqlite_path
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .unwrap_or("./rustcdc.db");
                        if path == ":memory:" {
                            return Ok(("sqlite::memory:".to_string(), DbDialect::Sqlite));
                        }
                        if path.starts_with("sqlite:") {
                            return Ok((normalize_sqlite_url(path, DbDialect::Sqlite), DbDialect::Sqlite));
                        }
                        let url = format!("sqlite://{}?mode=rwc", path);
                        Ok((url, DbDialect::Sqlite))
                    }
                    DbDialect::Postgres => {
                        let host = require_non_empty(self.host.as_deref(), "数据库主机地址")?;
                        validate_db_host(host)?;
                        let port = self.port.unwrap_or(5432);
                        let database = require_non_empty(self.database.as_deref(), "数据库名")?;
                        let username = require_non_empty(self.username.as_deref(), "用户名")?;
                        let password = self.password.as_deref().unwrap_or("");
                        let user_enc = percent_encode_userinfo(username);
                        let auth = if password.is_empty() {
                            user_enc
                        } else {
                            format!("{}:{}", user_enc, percent_encode_userinfo(password))
                        };
                        let host_fmt = format_host_for_url(host);
                        let db_enc = percent_encode_path_segment(database);
                        let mut url = format!("postgres://{}@{}:{}/{}", auth, host_fmt, port, db_enc);
                        if let Some(ssl) = self.ssl_mode.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                            validate_pg_ssl_mode(ssl)?;
                            url.push_str(&format!("?sslmode={}", ssl));
                        }
                        Ok((url, DbDialect::Postgres))
                    }
                    DbDialect::MySql => {
                        let host = require_non_empty(self.host.as_deref(), "数据库主机地址")?;
                        validate_db_host(host)?;
                        let port = self.port.unwrap_or(3306);
                        let database = require_non_empty(self.database.as_deref(), "数据库名")?;
                        let username = require_non_empty(self.username.as_deref(), "用户名")?;
                        let password = self.password.as_deref().unwrap_or("");
                        let user_enc = percent_encode_userinfo(username);
                        let auth = if password.is_empty() {
                            user_enc
                        } else {
                            format!("{}:{}", user_enc, percent_encode_userinfo(password))
                        };
                        let host_fmt = format_host_for_url(host);
                        let db_enc = percent_encode_path_segment(database);
                        let mut url = format!("mysql://{}@{}:{}/{}", auth, host_fmt, port, db_enc);
                        if let Some(ssl) = self.ssl_mode.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                            validate_mysql_ssl_mode(ssl)?;
                            url.push_str(&format!("?ssl-mode={}", ssl));
                        }
                        Ok((url, DbDialect::MySql))
                    }
                }
            }
            other => Err(anyhow!("不支持的连接方式 '{}'，仅支持 form 或 url", other)),
        }
    }
}

pub fn parse_dialect(raw: &str) -> Result<DbDialect> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "sqlite" | "sqlite3" => Ok(DbDialect::Sqlite),
        "postgres" | "postgresql" | "pg" => Ok(DbDialect::Postgres),
        "mysql" | "mysql8" => Ok(DbDialect::MySql),
        other => Err(anyhow!(
            "不支持的元数据库类型 '{}'（仅支持 sqlite、postgres、mysql）",
            other
        )),
    }
}

pub fn detect_dialect_from_url(url: &str) -> Result<DbDialect> {
    let lower = url.trim().to_ascii_lowercase();
    if lower.starts_with("sqlite:") {
        Ok(DbDialect::Sqlite)
    } else if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        Ok(DbDialect::Postgres)
    } else if lower.starts_with("mysql://") {
        Ok(DbDialect::MySql)
    } else {
        Err(anyhow!(
            "无法识别的数据库连接串协议，必须以 sqlite://、postgres:// 或 mysql:// 开头"
        ))
    }
}

fn normalize_sqlite_url(raw: &str, dialect: DbDialect) -> String {
    if dialect != DbDialect::Sqlite {
        return raw.to_string();
    }
    if raw.contains(":memory:") || raw.contains('?') {
        return raw.to_string();
    }
    format!("{}?mode=rwc", raw)
}

fn require_non_empty<'a>(val: Option<&'a str>, field_label: &str) -> Result<&'a str> {
    val.map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("请填写{}", field_label))
}

fn validate_db_host(host: &str) -> Result<()> {
    if host.chars().any(|c| {
        c.is_whitespace() || c.is_control() || matches!(c, '/' | '?' | '#' | '@' | '\\')
    }) {
        return Err(anyhow!(
            "数据库主机地址 '{}' 包含非法字符（不允许空白或 / ? # @）",
            host
        ));
    }
    Ok(())
}

fn format_host_for_url(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{}]", host)
    } else {
        host.to_string()
    }
}

fn validate_pg_ssl_mode(mode: &str) -> Result<()> {
    match mode {
        "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full" => Ok(()),
        other => Err(anyhow!("无效的 PostgreSQL SSL 模式 '{}'", other)),
    }
}

fn validate_mysql_ssl_mode(mode: &str) -> Result<()> {
    match mode {
        "disabled" | "preferred" | "required" | "verify_ca" | "verify_identity" => Ok(()),
        other => Err(anyhow!("无效的 MySQL SSL 模式 '{}'", other)),
    }
}

/// RFC 3986 percent-encoding for URL userinfo (username / password).
pub fn percent_encode_userinfo(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

fn percent_encode_path_segment(input: &str) -> String {
    percent_encode_userinfo(input)
}

/// Redacts password inside a database URL for safe UI display and logs.
pub fn mask_database_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let rest = &url[scheme_end + 3..];
    let Some(at_idx) = rest.rfind('@') else {
        return url.to_string();
    };
    let userinfo = &rest[..at_idx];
    let host_part = &rest[at_idx + 1..];
    let masked_userinfo = match userinfo.find(':') {
        Some(colon) => format!("{}:******", &userinfo[..colon]),
        None => userinfo.to_string(),
    };
    format!("{}://{}@{}", &url[..scheme_end], masked_userinfo, host_part)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn form_postgres_url_percent_encodes_special_chars() {
        let input = DbConnectionInput {
            connect_mode: "form".into(),
            dialect: Some("postgres".into()),
            database_url: None,
            sqlite_path: None,
            host: Some("10.0.0.12".into()),
            port: Some(5432),
            database: Some("rustcdc_prod".into()),
            username: Some("cdc@admin".into()),
            password: Some("P@ss:w/rd#1%?".into()),
            ssl_mode: Some("require".into()),
        };
        let (url, dialect) = input.resolve().unwrap();
        assert_eq!(dialect, DbDialect::Postgres);
        assert_eq!(
            url,
            "postgres://cdc%40admin:P%40ss%3Aw%2Frd%231%25%3F@10.0.0.12:5432/rustcdc_prod?sslmode=require"
        );
        assert_eq!(
            mask_database_url(&url),
            "postgres://cdc%40admin:******@10.0.0.12:5432/rustcdc_prod?sslmode=require"
        );
    }

    #[test]
    fn form_mysql_and_sqlite_urls_resolve_cleanly() {
        let mysql = DbConnectionInput {
            connect_mode: "form".into(),
            dialect: Some("mysql".into()),
            database_url: None,
            sqlite_path: None,
            host: Some("db.internal".into()),
            port: Some(3306),
            database: Some("rustcdc".into()),
            username: Some("root".into()),
            password: Some("s3cr@t".into()),
            ssl_mode: Some("preferred".into()),
        };
        let (url, dialect) = mysql.resolve().unwrap();
        assert_eq!(dialect, DbDialect::MySql);
        assert_eq!(
            url,
            "mysql://root:s3cr%40t@db.internal:3306/rustcdc?ssl-mode=preferred"
        );

        let sqlite = DbConnectionInput {
            connect_mode: "form".into(),
            dialect: Some("sqlite".into()),
            database_url: None,
            sqlite_path: Some("./data/meta.db".into()),
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            ssl_mode: None,
        };
        let (sq_url, sq_dialect) = sqlite.resolve().unwrap();
        assert_eq!(sq_dialect, DbDialect::Sqlite);
        assert_eq!(sq_url, "sqlite://./data/meta.db?mode=rwc");
    }

    #[test]
    fn url_mode_rejects_mismatched_dialect() {
        let bad = DbConnectionInput {
            connect_mode: "url".into(),
            dialect: Some("postgres".into()),
            database_url: Some("mysql://root:pass@127.0.0.1:3306/rustcdc".into()),
            sqlite_path: None,
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            ssl_mode: None,
        };
        assert!(bad.resolve().is_err());
    }

    #[test]
    fn form_mode_rejects_injected_host_chars() {
        for bad_host in [
            "10.0.0.1/evil",
            "10.0.0.1?sslmode=disable",
            "10.0.0.1#frag",
            "user@10.0.0.1",
            "10.0.0.1 5432",
        ] {
            let input = DbConnectionInput {
                connect_mode: "form".into(),
                dialect: Some("postgres".into()),
                database_url: None,
                sqlite_path: None,
                host: Some(bad_host.into()),
                port: Some(5432),
                database: Some("rustcdc".into()),
                username: Some("cdc".into()),
                password: Some("pass".into()),
                ssl_mode: None,
            };
            assert!(
                input.resolve().is_err(),
                "expected host '{}' to be rejected",
                bad_host
            );
        }
    }

    #[test]
    fn persisted_config_atomic_roundtrip() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "rustcdc-cfg-test-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let cfg_path = tmp_dir.join("rustcdc.config.json");
        assert!(load_persisted_config(&cfg_path).unwrap().is_none());

        let cfg = PersistedConfig {
            config_version: CONFIG_SCHEMA_VERSION,
            database_url: "sqlite://./rustcdc.db?mode=rwc".into(),
            db_dialect: "sqlite".into(),
            master_key: generate_master_key(),
            public_url: "http://192.168.1.10:8080".into(),
            wal_dir: "./wal".into(),
            embedded_agent: true,
            metrics_token: Some("tok_123".into()),
            installed_at: crate::db::now_iso(),
            installed_version: env!("CARGO_PKG_VERSION").into(),
        };
        save_persisted_config(&cfg_path, &cfg).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&cfg_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let loaded = load_persisted_config(&cfg_path).unwrap().unwrap();
        assert_eq!(loaded.database_url, cfg.database_url);
        assert_eq!(loaded.master_key, cfg.master_key);
        assert!(loaded.embedded_agent);
        assert_eq!(loaded.metrics_token.as_deref(), Some("tok_123"));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
