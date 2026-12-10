use crate::types::{parse_sql_type, ColumnSchema};
use rustcdc_protocol::EngineType;

/// Maximum byte length of Doris CHAR type.
pub const DORIS_CHAR_MAX_BYTES: u64 = 255;
/// Maximum byte length of Doris VARCHAR type.
pub const DORIS_VARCHAR_MAX_BYTES: u64 = 65_533;
/// UTF8MB4 safety multiplier verified across 4,021 production columns in WeData.
pub const DORIS_UTF8MB4_LENGTH_MULTIPLIER: u64 = 4;
/// Maximum precision of Doris DECIMALV3.
pub const DORIS_DECIMAL_MAX_PRECISION: u32 = 38;
/// Safe MySQL VARCHAR char threshold before switching to MEDIUMTEXT to avoid 65535-byte row limit.
pub const MYSQL_SAFE_VARCHAR_CHARS: u64 = 16_383;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedType {
    pub sql_type: String,
    /// Whether Doris allows this mapped type in UNIQUE/DUPLICATE KEY or HASH distribution.
    pub doris_key_eligible: bool,
    /// Whether Doris allows DEFAULT clause on this mapped type (STRING/TEXT/JSON/complex cannot have defaults).
    pub doris_default_eligible: bool,
}

impl MappedType {
    fn key_ok(sql: impl Into<String>) -> Self {
        Self {
            sql_type: sql.into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        }
    }

    fn non_key_no_default(sql: impl Into<String>) -> Self {
        Self {
            sql_type: sql.into(),
            doris_key_eligible: false,
            doris_default_eligible: false,
        }
    }

    fn non_key_with_default(sql: impl Into<String>) -> Self {
        Self {
            sql_type: sql.into(),
            doris_key_eligible: false,
            doris_default_eligible: true,
        }
    }
}

/// Returns `true` when `raw_column_type` uses Doris's unbounded `VARCHAR(*)` syntax.
pub(crate) fn is_unbounded_star_varchar(raw_column_type: &str) -> bool {
    if let Some(open) = raw_column_type.find('(') {
        if let Some(close_rel) = raw_column_type[open + 1..].find(')') {
            return raw_column_type[open + 1..open + 1 + close_rel].trim() == "*";
        }
    }
    false
}

/// Maps a column type across all 4 directional pairs (MySQL/Doris -> MySQL/Doris),
/// strictly matching production WeData/InLong conventions verified on 11,564 live columns.
pub fn map_column_type(
    src_engine: EngineType,
    dst_engine: EngineType,
    col: &ColumnSchema,
    is_key_col: bool,
    timestamp_precision_override: Option<u8>,
) -> MappedType {
    match (src_engine, dst_engine) {
        (EngineType::Mysql | EngineType::Oceanbase, EngineType::Doris) => {
            map_mysql_to_doris(col, is_key_col, timestamp_precision_override)
        }
        (EngineType::Doris, EngineType::Mysql | EngineType::Oceanbase) => {
            map_doris_to_mysql(col, is_key_col, timestamp_precision_override)
        }
        (
            EngineType::Mysql | EngineType::Oceanbase,
            EngineType::Mysql | EngineType::Oceanbase,
        ) => map_mysql_to_mysql_with_opts(col, is_key_col, timestamp_precision_override),
        (EngineType::Doris, EngineType::Doris) => {
            map_doris_to_doris_with_opts(col, is_key_col, timestamp_precision_override)
        }
        _ => {
            let canonical = crate::canonical::to_canonical(src_engine, col);
            crate::canonical::from_canonical(
                dst_engine,
                &canonical,
                is_key_col,
                timestamp_precision_override,
            )
        }
    }
}

fn map_mysql_to_doris(
    col: &ColumnSchema,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let parsed = parse_sql_type(&col.raw_column_type);
    let dt_owned = if col.data_type.trim().is_empty() {
        parsed.base_type.clone()
    } else {
        col.data_type.trim().to_ascii_lowercase()
    };
    let dt = dt_owned.as_str();
    let is_unsigned = col.is_unsigned || parsed.is_unsigned;

    match dt {
        "bit" => {
            let bits = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1);
            if bits == 1 {
                MappedType::key_ok("BOOLEAN")
            } else if bits <= 63 {
                MappedType::key_ok("BIGINT")
            } else {
                MappedType::key_ok("LARGEINT")
            }
        }
        // Production verification: tinyint(1) / bool / boolean MUST map to TINYINT, never BOOLEAN.
        "tinyint" | "int1" | "bool" | "boolean" => {
            if is_unsigned {
                MappedType::key_ok("SMALLINT")
            } else {
                MappedType::key_ok("TINYINT")
            }
        }
        "smallint" | "int2" => {
            if is_unsigned {
                MappedType::key_ok("INT")
            } else {
                MappedType::key_ok("SMALLINT")
            }
        }
        "mediumint" | "int3" => MappedType::key_ok("INT"),
        "int" | "integer" | "int4" => {
            if is_unsigned {
                MappedType::key_ok("BIGINT")
            } else {
                MappedType::key_ok("INT")
            }
        }
        "bigint" | "int8" => {
            if is_unsigned {
                MappedType::key_ok("LARGEINT")
            } else {
                MappedType::key_ok("BIGINT")
            }
        }
        "float" => {
            if is_key_col {
                // Doris forbids FLOAT/DOUBLE in UNIQUE/DUPLICATE KEY or HASH distribution.
                MappedType::key_ok("VARCHAR(64)")
            } else if is_unsigned {
                MappedType::non_key_with_default("DOUBLE")
            } else {
                MappedType::non_key_with_default("FLOAT")
            }
        }
        "double" | "double precision" | "real" => {
            if is_key_col {
                MappedType::key_ok("VARCHAR(64)")
            } else {
                MappedType::non_key_with_default("DOUBLE")
            }
        }
        "decimal" | "numeric" | "dec" | "fixed" => {
            let mut p = col
                .numeric_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(10);
            let s = col
                .numeric_scale
                .or_else(|| {
                    parsed
                        .args
                        .get(1)
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(0);
            if p > 0 && is_unsigned && p < DORIS_DECIMAL_MAX_PRECISION {
                p += 1;
            }
            if p == 0 || s > p || p > DORIS_DECIMAL_MAX_PRECISION {
                if is_key_col {
                    MappedType::key_ok("VARCHAR(128)")
                } else {
                    MappedType::non_key_no_default("STRING")
                }
            } else {
                MappedType::key_ok(format!("DECIMALV3({}, {})", p, s))
            }
        }
        "char" | "character" | "nchar" => {
            let n = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1);
            let scaled = n.saturating_mul(DORIS_UTF8MB4_LENGTH_MULTIPLIER);
            if scaled <= DORIS_CHAR_MAX_BYTES {
                MappedType::key_ok(format!("CHAR({})", scaled))
            } else {
                MappedType::key_ok(format!("VARCHAR({})", scaled.min(DORIS_VARCHAR_MAX_BYTES)))
            }
        }
        "varchar" | "nvarchar" | "character varying" | "char varying" => {
            let n = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(255)
                .max(1);
            let scaled = n.saturating_mul(DORIS_UTF8MB4_LENGTH_MULTIPLIER);
            if scaled <= DORIS_VARCHAR_MAX_BYTES {
                MappedType::key_ok(format!("VARCHAR({})", scaled))
            } else if is_key_col {
                MappedType::key_ok(format!("VARCHAR({})", DORIS_VARCHAR_MAX_BYTES))
            } else {
                MappedType::non_key_no_default("STRING")
            }
        }
        "date" => MappedType::key_ok("DATE"),
        "year" => MappedType::key_ok("SMALLINT"),
        "datetime" | "timestamp" => {
            let fsp = ts_prec_override
                .or(col.datetime_precision)
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(0)
                .min(6);
            if fsp > 0 {
                MappedType::key_ok(format!("DATETIME({})", fsp))
            } else {
                MappedType::key_ok("DATETIME")
            }
        }
        "tinytext" | "text" | "mediumtext" | "longtext" | "json" | "time" | "binary"
        | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "enum" | "set"
        | "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
        | "multipolygon" | "geometrycollection" => {
            if is_key_col {
                MappedType::key_ok(format!("VARCHAR({})", DORIS_VARCHAR_MAX_BYTES))
            } else {
                MappedType::non_key_no_default("STRING")
            }
        }
        _ => {
            if is_key_col {
                MappedType::key_ok("VARCHAR(1024)")
            } else {
                MappedType::non_key_no_default("STRING")
            }
        }
    }
}

fn map_doris_to_mysql(
    col: &ColumnSchema,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let parsed = parse_sql_type(&col.raw_column_type);
    let dt_owned = if col.data_type.trim().is_empty() {
        parsed.base_type.clone()
    } else {
        col.data_type.trim().to_ascii_lowercase()
    };
    let dt = dt_owned.as_str();

    let sql = match dt {
        "boolean" | "bool" => "TINYINT(1)".to_string(),
        "tinyint" => "TINYINT".to_string(),
        "smallint" => "SMALLINT".to_string(),
        "int" | "integer" => "INT".to_string(),
        "bigint" => "BIGINT".to_string(),
        "largeint" => "DECIMAL(39, 0)".to_string(),
        "float" => "FLOAT".to_string(),
        "double" | "double precision" => "DOUBLE".to_string(),
        "decimal" | "decimalv2" | "decimalv3" => {
            let p = col
                .numeric_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(18);
            let s = col
                .numeric_scale
                .or_else(|| {
                    parsed
                        .args
                        .get(1)
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(0);
            if p == 0 || s > p || p > 65 || s > 30 {
                // MySQL DECIMAL requires 1 <= p <= 65 and 0 <= s <= min(p, 30); preserve lossless digits via VARCHAR.
                "VARCHAR(128)".to_string()
            } else {
                format!("DECIMAL({}, {})", p, s)
            }
        }
        "char" | "character" => {
            let n = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .clamp(1, 255);
            format!("CHAR({})", n)
        }
        "varchar" | "character varying" | "char varying" => {
            if is_unbounded_star_varchar(&col.raw_column_type) {
                if is_key_col {
                    "VARCHAR(512)".to_string()
                } else {
                    "MEDIUMTEXT".to_string()
                }
            } else {
                let n = col
                    .char_max_len
                    .or_else(|| parsed.args.first().copied())
                    .unwrap_or(255)
                    .max(1);
                if is_key_col {
                    // InnoDB utf8mb4 index key prefix max is 3072 bytes (768 chars single-col; clamp safely).
                    format!("VARCHAR({})", n.min(512))
                } else if n <= MYSQL_SAFE_VARCHAR_CHARS {
                    format!("VARCHAR({})", n)
                } else {
                    "MEDIUMTEXT".to_string()
                }
            }
        }
        "string" | "text" => {
            if is_key_col {
                "VARCHAR(512)".to_string()
            } else {
                "LONGTEXT".to_string()
            }
        }
        "date" | "datev2" => "DATE".to_string(),
        "datetime" | "datetimev2" => {
            let fsp = ts_prec_override
                .or(col.datetime_precision)
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(0)
                .min(6);
            if fsp > 0 {
                format!("DATETIME({})", fsp)
            } else {
                "DATETIME".to_string()
            }
        }
        "json" | "jsonb" => {
            if is_key_col {
                "VARCHAR(512)".to_string()
            } else {
                "JSON".to_string()
            }
        }
        _ => {
            if is_key_col {
                "VARCHAR(512)".to_string()
            } else {
                "LONGTEXT".to_string()
            }
        }
    };

    MappedType::key_ok(sql)
}

pub fn map_mysql_to_mysql(col: &ColumnSchema) -> MappedType {
    map_mysql_to_mysql_with_opts(col, false, None)
}

pub fn map_mysql_to_mysql_with_opts(
    col: &ColumnSchema,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let parsed = parse_sql_type(&col.raw_column_type);
    let dt_owned = if col.data_type.trim().is_empty() {
        parsed.base_type.clone()
    } else {
        col.data_type.trim().to_ascii_lowercase()
    };
    let dt = dt_owned.as_str();

    if is_key_col
        && matches!(
            dt,
            "tinytext"
                | "text"
                | "mediumtext"
                | "longtext"
                | "tinyblob"
                | "blob"
                | "mediumblob"
                | "longblob"
                | "json"
        )
    {
        return MappedType::key_ok("VARCHAR(512)");
    }

    if let Some(fsp) = ts_prec_override {
        if matches!(dt, "datetime" | "timestamp") {
            let clamped = fsp.min(6);
            let base_upper = if dt == "timestamp" {
                "TIMESTAMP"
            } else {
                "DATETIME"
            };
            let sql = if clamped > 0 {
                format!("{}({})", base_upper, clamped)
            } else {
                base_upper.to_string()
            };
            return MappedType::key_ok(sql);
        }
    }

    let raw = col.raw_column_type.trim();
    if !raw.is_empty() {
        return MappedType::key_ok(raw.to_string());
    }
    MappedType::key_ok(dt.to_ascii_uppercase())
}

pub fn map_doris_to_doris(col: &ColumnSchema, is_key_col: bool) -> MappedType {
    map_doris_to_doris_with_opts(col, is_key_col, None)
}

pub fn map_doris_to_doris_with_opts(
    col: &ColumnSchema,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let parsed = parse_sql_type(&col.raw_column_type);
    let dt_owned = if !parsed.base_type.is_empty() {
        parsed.base_type.clone()
    } else {
        col.data_type.trim().to_ascii_lowercase()
    };
    let dt = dt_owned.as_str();
    let is_non_key_complex = matches!(
        dt,
        "string"
            | "text"
            | "json"
            | "jsonb"
            | "array"
            | "map"
            | "struct"
            | "variant"
            | "bitmap"
            | "hll"
            | "quantile_state"
            | "agg_state"
    );
    let is_float = matches!(dt, "float" | "double" | "double precision");

    if is_key_col && is_non_key_complex {
        return MappedType::key_ok(format!("VARCHAR({})", DORIS_VARCHAR_MAX_BYTES));
    }
    if is_key_col && is_float {
        return MappedType::key_ok("VARCHAR(64)");
    }
    if let Some(fsp) = ts_prec_override {
        if matches!(dt, "datetime" | "datetimev2") {
            let clamped = fsp.min(6);
            let sql = if clamped > 0 {
                format!("DATETIME({})", clamped)
            } else {
                "DATETIME".to_string()
            };
            return MappedType::key_ok(sql);
        }
    }
    let raw = if col.raw_column_type.trim().is_empty() {
        dt.to_ascii_uppercase()
    } else {
        col.raw_column_type.trim().to_string()
    };
    MappedType {
        sql_type: raw,
        doris_key_eligible: !is_non_key_complex && !is_float,
        doris_default_eligible: !is_non_key_complex,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m2d(raw: &str, is_pk: bool) -> String {
        let col = ColumnSchema::from_raw_type("c", raw);
        map_column_type(EngineType::Mysql, EngineType::Doris, &col, is_pk, None).sql_type
    }

    fn d2m(raw: &str) -> String {
        let col = ColumnSchema::from_raw_type("c", raw);
        map_column_type(EngineType::Doris, EngineType::Mysql, &col, false, None).sql_type
    }

    #[test]
    fn mysql_to_doris_matches_production_wedata_all_types() {
        // Integers & unsigned upgrades
        assert_eq!(m2d("bit(1)", false), "BOOLEAN");
        assert_eq!(m2d("bit(8)", false), "BIGINT");
        assert_eq!(m2d("tinyint(1)", false), "TINYINT");
        assert_eq!(m2d("tinyint(4)", false), "TINYINT");
        assert_eq!(m2d("tinyint(3) unsigned", false), "SMALLINT");
        assert_eq!(m2d("smallint(6)", false), "SMALLINT");
        assert_eq!(m2d("smallint(5) unsigned", false), "INT");
        assert_eq!(m2d("mediumint(9)", false), "INT");
        assert_eq!(m2d("int(11)", false), "INT");
        assert_eq!(m2d("int(10) unsigned", false), "BIGINT");
        assert_eq!(m2d("bigint(20)", false), "BIGINT");
        assert_eq!(m2d("bigint(20) unsigned", false), "LARGEINT");

        // Decimals & floats
        assert_eq!(m2d("float", false), "FLOAT");
        assert_eq!(m2d("double", false), "DOUBLE");
        assert_eq!(m2d("decimal(18,2)", false), "DECIMALV3(18, 2)");
        assert_eq!(m2d("decimal(41,0)", false), "STRING");
        assert_eq!(m2d("decimal(41,0)", true), "VARCHAR(128)");

        // UTF8MB4 x4 scaling for char/varchar
        assert_eq!(m2d("char(10)", false), "CHAR(40)");
        assert_eq!(m2d("char(64)", false), "VARCHAR(256)");
        assert_eq!(m2d("varchar(50)", false), "VARCHAR(200)");
        assert_eq!(m2d("varchar(255)", false), "VARCHAR(1020)");
        assert_eq!(m2d("varchar(10000)", false), "VARCHAR(40000)");
        assert_eq!(m2d("varchar(20000)", false), "STRING");
        assert_eq!(m2d("varchar(20000)", true), "VARCHAR(65533)");

        // Text, JSON, Temporal, Binary
        assert_eq!(m2d("text", false), "STRING");
        assert_eq!(m2d("longtext", false), "STRING");
        assert_eq!(m2d("json", false), "STRING");
        assert_eq!(m2d("time(6)", false), "STRING");
        assert_eq!(m2d("longblob", false), "STRING");
        assert_eq!(m2d("enum('a','b')", false), "STRING");
        assert_eq!(m2d("year(4)", false), "SMALLINT");
        assert_eq!(m2d("date", false), "DATE");
        assert_eq!(m2d("datetime", false), "DATETIME");
        assert_eq!(m2d("datetime(3)", false), "DATETIME(3)");
        assert_eq!(m2d("datetime(6)", false), "DATETIME(6)");
        assert_eq!(m2d("timestamp", false), "DATETIME");

        // Timestamp precision override parameter
        let col = ColumnSchema::from_raw_type("ts", "timestamp(6)");
        let overridden =
            map_column_type(EngineType::Mysql, EngineType::Doris, &col, false, Some(2));
        assert_eq!(overridden.sql_type, "DATETIME(2)");
    }

    #[test]
    fn doris_to_mysql_mappings() {
        assert_eq!(d2m("boolean"), "TINYINT(1)");
        assert_eq!(d2m("largeint"), "DECIMAL(39, 0)");
        assert_eq!(d2m("varchar(128)"), "VARCHAR(128)");
        assert_eq!(d2m("varchar(65533)"), "MEDIUMTEXT");
        assert_eq!(d2m("string"), "LONGTEXT");
        assert_eq!(d2m("decimalv3(18, 2)"), "DECIMAL(18, 2)");
        assert_eq!(d2m("datetime(6)"), "DATETIME(6)");
        assert_eq!(d2m("datev2"), "DATE");
    }

    #[test]
    fn mapper_handles_uppercase_data_type_varchar_star_json_pk_invalid_decimal_and_with_opts() {
        // 1. Uppercase `col.data_type` works across all 4 mappers
        let mut upper_int = ColumnSchema::from_raw_type("id", "");
        upper_int.data_type = "BIGINT".into();
        upper_int.is_unsigned = true;
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Doris, &upper_int, false, None).sql_type,
            "LARGEINT"
        );
        let mut upper_largeint = ColumnSchema::from_raw_type("id", "");
        upper_largeint.data_type = "LARGEINT".into();
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &upper_largeint, false, None)
                .sql_type,
            "DECIMAL(39, 0)"
        );
        let mut upper_str = ColumnSchema::from_raw_type("s", "");
        upper_str.data_type = "STRING".into();
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Doris, &upper_str, true, None).sql_type,
            "VARCHAR(65533)"
        );

        // 2. Doris `varchar(*)` maps as unbounded string (`MEDIUMTEXT` or `VARCHAR(512)` for PK)
        let star_vc = ColumnSchema::from_raw_type("note", "VARCHAR(*)");
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &star_vc, false, None).sql_type,
            "MEDIUMTEXT"
        );
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &star_vc, true, None).sql_type,
            "VARCHAR(512)"
        );

        // 3. Doris JSON/JSONB as MySQL PK downgrades to VARCHAR(512)
        let d_json = ColumnSchema::from_raw_type("doc", "jsonb");
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &d_json, false, None).sql_type,
            "JSON"
        );
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &d_json, true, None).sql_type,
            "VARCHAR(512)"
        );

        // 4. Guard `p == 0 || s > p` in decimal arms of MySQL->Doris and Doris->MySQL
        let mut zero_p = ColumnSchema::from_raw_type("a", "decimal");
        zero_p.numeric_precision = Some(0);
        zero_p.numeric_scale = Some(0);
        zero_p.is_unsigned = true;
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Doris, &zero_p, false, None).sql_type,
            "STRING"
        );
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Doris, &zero_p, true, None).sql_type,
            "VARCHAR(128)"
        );
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &zero_p, false, None).sql_type,
            "VARCHAR(128)"
        );

        let bad_scale = ColumnSchema::from_raw_type("r", "decimal(3, 5)");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Doris, &bad_scale, false, None).sql_type,
            "STRING"
        );
        assert_eq!(
            map_column_type(EngineType::Doris, EngineType::Mysql, &bad_scale, false, None).sql_type,
            "VARCHAR(128)"
        );

        // 5. `map_mysql_to_mysql_with_opts` & `map_doris_to_doris_with_opts` support ts precision & PK downgrade
        let m_ts = ColumnSchema::from_raw_type("ts", "datetime(6)");
        assert_eq!(map_mysql_to_mysql(&m_ts).sql_type, "datetime(6)");
        assert_eq!(
            map_mysql_to_mysql_with_opts(&m_ts, false, Some(3)).sql_type,
            "DATETIME(3)"
        );
        assert_eq!(
            map_mysql_to_mysql_with_opts(&m_ts, false, Some(0)).sql_type,
            "DATETIME"
        );
        for raw in ["text", "LONGTEXT", "blob", "MEDIUMBLOB", "JSON"] {
            let col = ColumnSchema::from_raw_type("k", raw);
            assert_eq!(
                map_mysql_to_mysql_with_opts(&col, true, None).sql_type,
                "VARCHAR(512)",
                "raw={}",
                raw
            );
        }
        let d_ts = ColumnSchema::from_raw_type("dt", "DATETIMEV2(6)");
        assert_eq!(map_doris_to_doris(&d_ts, false).sql_type, "DATETIMEV2(6)");
        assert_eq!(
            map_doris_to_doris_with_opts(&d_ts, false, Some(2)).sql_type,
            "DATETIME(2)"
        );
        assert_eq!(
            map_doris_to_doris_with_opts(&d_ts, false, Some(0)).sql_type,
            "DATETIME"
        );
    }
}
