use anyhow::{anyhow, Result};
use sqlx::{mysql::MySqlRow, postgres::PgRow, sqlite::SqliteRow, Row};

#[derive(Debug, Clone)]
pub enum DbParam {
    Int(i64),
    Float(f64),
    Text(String),
    OptInt(Option<i64>),
    OptFloat(Option<f64>),
    OptText(Option<String>),
}

impl From<i64> for DbParam {
    fn from(v: i64) -> Self {
        DbParam::Int(v)
    }
}
impl From<i32> for DbParam {
    fn from(v: i32) -> Self {
        DbParam::Int(v as i64)
    }
}
impl From<bool> for DbParam {
    fn from(v: bool) -> Self {
        DbParam::Int(if v { 1 } else { 0 })
    }
}
impl From<f64> for DbParam {
    fn from(v: f64) -> Self {
        DbParam::Float(v)
    }
}
impl From<String> for DbParam {
    fn from(v: String) -> Self {
        DbParam::Text(v)
    }
}
impl From<&str> for DbParam {
    fn from(v: &str) -> Self {
        DbParam::Text(v.to_string())
    }
}
impl From<Option<i64>> for DbParam {
    fn from(v: Option<i64>) -> Self {
        DbParam::OptInt(v)
    }
}
impl From<Option<i32>> for DbParam {
    fn from(v: Option<i32>) -> Self {
        DbParam::OptInt(v.map(|x| x as i64))
    }
}
impl From<Option<f64>> for DbParam {
    fn from(v: Option<f64>) -> Self {
        DbParam::OptFloat(v)
    }
}
impl From<Option<String>> for DbParam {
    fn from(v: Option<String>) -> Self {
        DbParam::OptText(v)
    }
}
impl From<Option<&str>> for DbParam {
    fn from(v: Option<&str>) -> Self {
        DbParam::OptText(v.map(|s| s.to_string()))
    }
}

pub enum DbRow {
    Sqlite(SqliteRow),
    Postgres(PgRow),
    MySql(MySqlRow),
}

fn parse_numeric_str_to_i64(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(v) = trimmed.parse::<i64>() {
        return Some(v);
    }
    if let Some((int_part, frac_part)) = trimmed.split_once('.') {
        if frac_part.chars().all(|c| c == '0') {
            if let Ok(v) = int_part.parse::<i64>() {
                return Some(v);
            }
        }
    }
    trimmed
        .parse::<f64>()
        .ok()
        .filter(|f| f.is_finite())
        .map(|f| f as i64)
}

impl DbRow {
    pub fn get_i64(&self, col: &str) -> Result<i64> {
        self.get_opt_i64(col)?
            .ok_or_else(|| anyhow!("column '{}' is NULL (expected i64)", col))
    }

    pub fn get_opt_i64(&self, col: &str) -> Result<Option<i64>> {
        match self {
            DbRow::Sqlite(r) => {
                if let Ok(v) = r.try_get::<Option<i64>, _>(col) {
                    return Ok(v);
                }
                if let Ok(v) = r.try_get::<Option<i32>, _>(col) {
                    return Ok(v.map(|x| x as i64));
                }
                if let Ok(v) = r.try_get::<Option<String>, _>(col) {
                    return match v {
                        None => Ok(None),
                        Some(s) => parse_numeric_str_to_i64(&s)
                            .map(Some)
                            .ok_or_else(|| anyhow!("sqlite get_opt_i64({}): invalid numeric '{}'", col, s)),
                    };
                }
                r.try_get::<Option<f64>, _>(col)
                    .map(|o| o.map(|v| v as i64))
                    .map_err(|e| anyhow!("sqlite get_opt_i64({}): {}", col, e))
            }
            DbRow::Postgres(r) => {
                if let Ok(v) = r.try_get::<Option<i64>, _>(col) {
                    return Ok(v);
                }
                if let Ok(v) = r.try_get::<Option<i32>, _>(col) {
                    return Ok(v.map(|x| x as i64));
                }
                if let Ok(v) = r.try_get::<Option<i16>, _>(col) {
                    return Ok(v.map(|x| x as i64));
                }
                if let Ok(v) = r.try_get::<Option<String>, _>(col) {
                    return match v {
                        None => Ok(None),
                        Some(s) => parse_numeric_str_to_i64(&s)
                            .map(Some)
                            .ok_or_else(|| anyhow!("postgres get_opt_i64({}): invalid numeric '{}'", col, s)),
                    };
                }
                r.try_get::<Option<f64>, _>(col)
                    .map(|o| o.map(|v| v as i64))
                    .map_err(|e| anyhow!("postgres get_opt_i64({}): {}", col, e))
            }
            DbRow::MySql(r) => {
                if let Ok(v) = r.try_get::<Option<i64>, _>(col) {
                    return Ok(v);
                }
                if let Ok(v) = r.try_get::<Option<i32>, _>(col) {
                    return Ok(v.map(|x| x as i64));
                }
                if let Ok(v) = r.try_get::<Option<u64>, _>(col) {
                    return Ok(v.map(|x| x as i64));
                }
                if let Ok(v) = r.try_get::<Option<String>, _>(col) {
                    return match v {
                        None => Ok(None),
                        Some(s) => parse_numeric_str_to_i64(&s)
                            .map(Some)
                            .ok_or_else(|| anyhow!("mysql get_opt_i64({}): invalid numeric '{}'", col, s)),
                    };
                }
                if let Ok(v) = r.try_get::<Option<Vec<u8>>, _>(col) {
                    return match v {
                        None => Ok(None),
                        Some(bytes) => {
                            let s = String::from_utf8_lossy(&bytes);
                            parse_numeric_str_to_i64(&s)
                                .map(Some)
                                .ok_or_else(|| anyhow!("mysql get_opt_i64({}): invalid numeric '{}'", col, s))
                        }
                    };
                }
                r.try_get::<Option<f64>, _>(col)
                    .map(|o| o.map(|v| v as i64))
                    .map_err(|e| anyhow!("mysql get_opt_i64({}): {}", col, e))
            }
        }
    }

    pub fn get_bool(&self, col: &str) -> Result<bool> {
        Ok(self.get_opt_i64(col)?.unwrap_or(0) != 0)
    }

    pub fn get_f64(&self, col: &str) -> Result<f64> {
        Ok(self.get_opt_f64(col)?.unwrap_or(0.0))
    }

    pub fn get_opt_f64(&self, col: &str) -> Result<Option<f64>> {
        match self {
            DbRow::Sqlite(r) => r
                .try_get::<Option<f64>, _>(col)
                .or_else(|_| r.try_get::<Option<i64>, _>(col).map(|o| o.map(|v| v as f64)))
                .map_err(|e| anyhow!("sqlite get_opt_f64({}): {}", col, e)),
            DbRow::Postgres(r) => r
                .try_get::<Option<f64>, _>(col)
                .or_else(|_| r.try_get::<Option<f32>, _>(col).map(|o| o.map(|v| v as f64)))
                .or_else(|_| r.try_get::<Option<i64>, _>(col).map(|o| o.map(|v| v as f64)))
                .map_err(|e| anyhow!("postgres get_opt_f64({}): {}", col, e)),
            DbRow::MySql(r) => r
                .try_get::<Option<f64>, _>(col)
                .or_else(|_| r.try_get::<Option<f32>, _>(col).map(|o| o.map(|v| v as f64)))
                .or_else(|_| r.try_get::<Option<i64>, _>(col).map(|o| o.map(|v| v as f64)))
                .map_err(|e| anyhow!("mysql get_opt_f64({}): {}", col, e)),
        }
    }

    pub fn get_str(&self, col: &str) -> Result<String> {
        self.get_opt_str(col)?
            .ok_or_else(|| anyhow!("column '{}' is NULL (expected String)", col))
    }

    pub fn get_opt_str(&self, col: &str) -> Result<Option<String>> {
        match self {
            DbRow::Sqlite(r) => r
                .try_get::<Option<String>, _>(col)
                .map_err(|e| anyhow!("sqlite get_opt_str({}): {}", col, e)),
            DbRow::Postgres(r) => r
                .try_get::<Option<String>, _>(col)
                .map_err(|e| anyhow!("postgres get_opt_str({}): {}", col, e)),
            DbRow::MySql(r) => r
                .try_get::<Option<String>, _>(col)
                .or_else(|_| {
                    r.try_get::<Option<Vec<u8>>, _>(col)
                        .map(|o| o.map(|b| String::from_utf8_lossy(&b).to_string()))
                })
                .map_err(|e| anyhow!("mysql get_opt_str({}): {}", col, e)),
        }
    }

    pub fn get_json(&self, col: &str) -> serde_json::Value {
        self.get_opt_str(col)
            .ok()
            .flatten()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(serde_json::Value::Null)
    }
}
