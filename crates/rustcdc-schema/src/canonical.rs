use crate::mapper::{
    MappedType, DORIS_CHAR_MAX_BYTES, DORIS_DECIMAL_MAX_PRECISION, DORIS_VARCHAR_MAX_BYTES,
    MYSQL_SAFE_VARCHAR_CHARS, DORIS_UTF8MB4_LENGTH_MULTIPLIER,
};
use crate::types::{parse_sql_type, ColumnSchema};
use rustcdc_protocol::EngineType;

/// Engine-neutral canonical logical data type (2N hub-and-spoke mapping).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CanonicalLogicalType {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Decimal { precision: u32, scale: u32 },
    Char { max_chars: u64 },
    Varchar { max_chars: u64 },
    String,
    Binary,
    Date,
    Time { precision: u8 },
    Timestamp { precision: u8, with_tz: bool },
    Json,
    Array,
    Map,
    Struct,
}

/// Converts a source-engine `ColumnSchema` into a `CanonicalLogicalType`.
pub fn to_canonical(src_engine: EngineType, col: &ColumnSchema) -> CanonicalLogicalType {
    let parsed = parse_sql_type(&col.raw_column_type);
    let raw_lower = col.raw_column_type.trim().to_ascii_lowercase();
    let dt = if !col.data_type.is_empty() {
        col.data_type.to_ascii_lowercase()
    } else {
        parsed.base_type.clone()
    };
    let is_unsigned = col.is_unsigned || parsed.is_unsigned;

    match src_engine {
        EngineType::Postgres => pg_to_canonical(&dt, &raw_lower, col, &parsed),
        EngineType::Elasticsearch => es_to_canonical(&dt),
        EngineType::Mongodb => mongo_to_canonical(&dt),
        EngineType::Mysql | EngineType::Doris => {
            sql_to_canonical(&dt, is_unsigned, col, &parsed)
        }
        EngineType::Kafka | EngineType::Cos | EngineType::Redis => {
            generic_to_canonical(&dt, col, &parsed)
        }
    }
}

fn sql_to_canonical(
    dt: &str,
    is_unsigned: bool,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "bit" => {
            let bits = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1);
            if bits == 1 {
                CanonicalLogicalType::Boolean
            } else if bits <= 63 {
                CanonicalLogicalType::Int64
            } else {
                CanonicalLogicalType::Int128
            }
        }
        "tinyint" | "int1" => {
            if is_unsigned {
                CanonicalLogicalType::UInt8
            } else {
                CanonicalLogicalType::Int8
            }
        }
        "smallint" | "int2" | "year" => {
            if is_unsigned {
                CanonicalLogicalType::UInt16
            } else {
                CanonicalLogicalType::Int16
            }
        }
        "mediumint" | "int3" | "int" | "integer" | "int4" => {
            if is_unsigned {
                CanonicalLogicalType::UInt32
            } else {
                CanonicalLogicalType::Int32
            }
        }
        "bigint" | "int8" => {
            if is_unsigned {
                CanonicalLogicalType::UInt64
            } else {
                CanonicalLogicalType::Int64
            }
        }
        "largeint" => CanonicalLogicalType::Int128,
        "float" | "float4" => CanonicalLogicalType::Float32,
        "double" | "real" | "float8" => CanonicalLogicalType::Float64,
        "decimal" | "decimalv2" | "decimalv3" | "numeric" | "dec" | "fixed" => {
            let p = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(|v| *v as u32))
                .unwrap_or(18);
            let s = col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(|v| *v as u32))
                .unwrap_or(0);
            CanonicalLogicalType::Decimal {
                precision: p,
                scale: s,
            }
        }
        "char" | "character" | "nchar" => CanonicalLogicalType::Char {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1),
        },
        "varchar" | "nvarchar" | "character varying" => CanonicalLogicalType::Varchar {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(255)
                .max(1),
        },
        "date" | "datev2" => CanonicalLogicalType::Date,
        "time" => CanonicalLogicalType::Time {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(|v| *v as u8))
                .unwrap_or(0)
                .min(6),
        },
        "datetime" | "datetimev2" | "timestamp" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(|v| *v as u8))
                .unwrap_or(0)
                .min(6),
            with_tz: dt == "timestamp",
        },
        "json" | "jsonb" | "variant" => CanonicalLogicalType::Json,
        "array" => CanonicalLogicalType::Array,
        "map" => CanonicalLogicalType::Map,
        "struct" => CanonicalLogicalType::Struct,
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bytea" => {
            CanonicalLogicalType::Binary
        }
        _ => CanonicalLogicalType::String,
    }
}

fn pg_to_canonical(
    dt: &str,
    raw_lower: &str,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    if raw_lower.ends_with("[]") || dt == "array" || dt.starts_with('_') {
        return CanonicalLogicalType::Array;
    }
    if raw_lower.contains("timestamp with time zone") || dt == "timestamptz" {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(|v| *v as u8))
                .unwrap_or(6)
                .min(6),
            with_tz: true,
        };
    }
    if raw_lower.contains("timestamp without time zone") || dt == "timestamp" {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(|v| *v as u8))
                .unwrap_or(6)
                .min(6),
            with_tz: false,
        };
    }
    if raw_lower.contains("double precision") {
        return CanonicalLogicalType::Float64;
    }
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "int2" | "smallint" | "smallserial" => CanonicalLogicalType::Int16,
        "int4" | "integer" | "int" | "serial" => CanonicalLogicalType::Int32,
        "int8" | "bigint" | "bigserial" => CanonicalLogicalType::Int64,
        "float4" | "real" => CanonicalLogicalType::Float32,
        "float8" | "double" => CanonicalLogicalType::Float64,
        "money" => CanonicalLogicalType::Decimal {
            precision: 19,
            scale: 2,
        },
        "numeric" | "decimal" => {
            let prec = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(|v| *v as u32));
            match prec {
                Some(p) => {
                    let s = col
                        .numeric_scale
                        .or_else(|| parsed.args.get(1).map(|v| *v as u32))
                        .unwrap_or(0);
                    CanonicalLogicalType::Decimal {
                        precision: p,
                        scale: s,
                    }
                }
                // CONN-P1-3: Never silently narrow unconstrained PostgreSQL `NUMERIC` to
                // DECIMAL(18, 4). Mark as `(0, 0)` so Doris/MySQL map losslessly to STRING /
                // VARCHAR(128) while PG->PG preserves unconstrained `NUMERIC`.
                None => CanonicalLogicalType::Decimal {
                    precision: 0,
                    scale: 0,
                },
            }
        }
        "bpchar" | "char" | "character" => CanonicalLogicalType::Char {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1),
        },
        "varchar" | "character varying" => match col
            .char_max_len
            .or_else(|| parsed.args.first().copied())
        {
            Some(n) if n > 0 => CanonicalLogicalType::Varchar { max_chars: n },
            _ => CanonicalLogicalType::String,
        },
        "uuid" => CanonicalLogicalType::Varchar { max_chars: 36 },
        "inet" | "cidr" | "macaddr" => CanonicalLogicalType::Varchar { max_chars: 64 },
        "date" => CanonicalLogicalType::Date,
        "time" | "timetz" => CanonicalLogicalType::Time {
            precision: col.datetime_precision.unwrap_or(0).min(6),
        },
        "json" | "jsonb" => CanonicalLogicalType::Json,
        "bytea" => CanonicalLogicalType::Binary,
        _ => CanonicalLogicalType::String,
    }
}

fn es_to_canonical(dt: &str) -> CanonicalLogicalType {
    match dt {
        "boolean" | "bool" => CanonicalLogicalType::Boolean,
        "byte" => CanonicalLogicalType::Int8,
        "short" => CanonicalLogicalType::Int16,
        "integer" | "int" => CanonicalLogicalType::Int32,
        "long" | "bigint" => CanonicalLogicalType::Int64,
        "unsigned_long" => CanonicalLogicalType::UInt64,
        "float" | "half_float" => CanonicalLogicalType::Float32,
        "double" | "scaled_float" => CanonicalLogicalType::Float64,
        "date" | "date_nanos" | "datetime" | "timestamp" => CanonicalLogicalType::Timestamp {
            precision: 3,
            with_tz: true,
        },
        "keyword" | "constant_keyword" | "wildcard" | "ip" => {
            CanonicalLogicalType::Varchar { max_chars: 256 }
        }
        "binary" => CanonicalLogicalType::Binary,
        "nested" | "object" | "flattened" | "geo_point" | "geo_shape" | "json" => {
            CanonicalLogicalType::Json
        }
        _ => CanonicalLogicalType::String,
    }
}

fn mongo_to_canonical(dt: &str) -> CanonicalLogicalType {
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "int" | "int32" | "integer" => CanonicalLogicalType::Int32,
        "long" | "int64" | "bigint" => CanonicalLogicalType::Int64,
        "double" | "float" => CanonicalLogicalType::Float64,
        "decimal" | "decimal128" => CanonicalLogicalType::Decimal {
            precision: 34,
            scale: 8,
        },
        "objectid" | "oid" => CanonicalLogicalType::Varchar { max_chars: 64 },
        "date" | "datetime" | "timestamp" => CanonicalLogicalType::Timestamp {
            precision: 3,
            with_tz: true,
        },
        "bindata" | "binary" => CanonicalLogicalType::Binary,
        "array" => CanonicalLogicalType::Array,
        "object" | "document" | "json" => CanonicalLogicalType::Json,
        _ => CanonicalLogicalType::String,
    }
}

fn generic_to_canonical(
    dt: &str,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "int8" | "tinyint" => CanonicalLogicalType::Int8,
        "int16" | "smallint" => CanonicalLogicalType::Int16,
        "int32" | "int" | "integer" => CanonicalLogicalType::Int32,
        "int64" | "bigint" | "long" => CanonicalLogicalType::Int64,
        "uint64" => CanonicalLogicalType::UInt64,
        "float" | "float32" => CanonicalLogicalType::Float32,
        "double" | "float64" => CanonicalLogicalType::Float64,
        "decimal" | "numeric" => CanonicalLogicalType::Decimal {
            precision: col
                .numeric_precision
                .or_else(|| parsed.args.first().map(|v| *v as u32))
                .unwrap_or(18),
            scale: col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(|v| *v as u32))
                .unwrap_or(4),
        },
        "date" => CanonicalLogicalType::Date,
        "time" => CanonicalLogicalType::Time { precision: 0 },
        "datetime" | "timestamp" | "timestamptz" => CanonicalLogicalType::Timestamp {
            precision: col.datetime_precision.unwrap_or(3).min(6),
            with_tz: dt == "timestamptz",
        },
        "binary" | "bytes" | "bytea" => CanonicalLogicalType::Binary,
        "array" | "list" => CanonicalLogicalType::Array,
        "map" => CanonicalLogicalType::Map,
        "struct" => CanonicalLogicalType::Struct,
        "json" | "object" | "document" => CanonicalLogicalType::Json,
        "varchar" => match col
            .char_max_len
            .or_else(|| parsed.args.first().copied())
        {
            Some(n) if n > 0 => CanonicalLogicalType::Varchar { max_chars: n },
            _ => CanonicalLogicalType::String,
        },
        _ => CanonicalLogicalType::String,
    }
}

/// Converts a `CanonicalLogicalType` into a target-engine `MappedType`.
pub fn from_canonical(
    dst_engine: EngineType,
    canonical: &CanonicalLogicalType,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    match dst_engine {
        EngineType::Doris => canonical_to_doris(canonical, is_key_col, ts_prec_override),
        EngineType::Mysql => canonical_to_mysql(canonical, is_key_col, ts_prec_override),
        EngineType::Postgres => canonical_to_postgres(canonical, ts_prec_override),
        EngineType::Elasticsearch => canonical_to_es(canonical, is_key_col),
        EngineType::Kafka | EngineType::Cos | EngineType::Mongodb | EngineType::Redis => {
            canonical_to_logical(canonical)
        }
    }
}

fn canonical_to_doris(
    canonical: &CanonicalLogicalType,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    match canonical {
        CanonicalLogicalType::Boolean => MappedType {
            sql_type: "BOOLEAN".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::Int8 => MappedType {
            sql_type: "TINYINT".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::UInt8 | CanonicalLogicalType::Int16 => MappedType {
            sql_type: "SMALLINT".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::UInt16 | CanonicalLogicalType::Int32 => MappedType {
            sql_type: "INT".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::UInt32 | CanonicalLogicalType::Int64 => MappedType {
            sql_type: "BIGINT".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::UInt64 | CanonicalLogicalType::Int128 => MappedType {
            sql_type: "LARGEINT".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::Float32 => {
            if is_key_col {
                MappedType {
                    sql_type: "VARCHAR(64)".into(),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else {
                MappedType {
                    sql_type: "FLOAT".into(),
                    doris_key_eligible: false,
                    doris_default_eligible: true,
                }
            }
        }
        CanonicalLogicalType::Float64 => {
            if is_key_col {
                MappedType {
                    sql_type: "VARCHAR(64)".into(),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else {
                MappedType {
                    sql_type: "DOUBLE".into(),
                    doris_key_eligible: false,
                    doris_default_eligible: true,
                }
            }
        }
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > DORIS_DECIMAL_MAX_PRECISION || *scale > *precision {
                if is_key_col {
                    MappedType {
                        sql_type: "VARCHAR(128)".into(),
                        doris_key_eligible: true,
                        doris_default_eligible: true,
                    }
                } else {
                    MappedType {
                        sql_type: "STRING".into(),
                        doris_key_eligible: false,
                        doris_default_eligible: false,
                    }
                }
            } else {
                MappedType {
                    sql_type: format!("DECIMALV3({}, {})", precision, scale),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            }
        }
        CanonicalLogicalType::Char { max_chars } => {
            let scaled = max_chars.saturating_mul(DORIS_UTF8MB4_LENGTH_MULTIPLIER);
            let sql = if scaled <= DORIS_CHAR_MAX_BYTES {
                format!("CHAR({})", scaled)
            } else {
                format!("VARCHAR({})", scaled.min(DORIS_VARCHAR_MAX_BYTES))
            };
            MappedType {
                sql_type: sql,
                doris_key_eligible: true,
                doris_default_eligible: true,
            }
        }
        CanonicalLogicalType::Varchar { max_chars } => {
            let scaled = max_chars.saturating_mul(DORIS_UTF8MB4_LENGTH_MULTIPLIER);
            if scaled <= DORIS_VARCHAR_MAX_BYTES {
                MappedType {
                    sql_type: format!("VARCHAR({})", scaled),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else if is_key_col {
                MappedType {
                    sql_type: format!("VARCHAR({})", DORIS_VARCHAR_MAX_BYTES),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else {
                MappedType {
                    sql_type: "STRING".into(),
                    doris_key_eligible: false,
                    doris_default_eligible: false,
                }
            }
        }
        CanonicalLogicalType::Date => MappedType {
            sql_type: "DATE".into(),
            doris_key_eligible: true,
            doris_default_eligible: true,
        },
        CanonicalLogicalType::Timestamp { precision, .. } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(6);
            let sql = if fsp > 0 {
                format!("DATETIME({})", fsp)
            } else {
                "DATETIME".to_string()
            };
            MappedType {
                sql_type: sql,
                doris_key_eligible: true,
                doris_default_eligible: true,
            }
        }
        CanonicalLogicalType::Time { .. }
        | CanonicalLogicalType::String
        | CanonicalLogicalType::Binary
        | CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => {
            if is_key_col {
                MappedType {
                    sql_type: "VARCHAR(1024)".into(),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else {
                MappedType {
                    sql_type: "STRING".into(),
                    doris_key_eligible: false,
                    doris_default_eligible: false,
                }
            }
        }
    }
}

fn canonical_to_mysql(
    canonical: &CanonicalLogicalType,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "TINYINT(1)".into(),
        CanonicalLogicalType::Int8 => "TINYINT".into(),
        CanonicalLogicalType::UInt8 => "TINYINT UNSIGNED".into(),
        CanonicalLogicalType::Int16 => "SMALLINT".into(),
        CanonicalLogicalType::UInt16 => "SMALLINT UNSIGNED".into(),
        CanonicalLogicalType::Int32 => "INT".into(),
        CanonicalLogicalType::UInt32 => "INT UNSIGNED".into(),
        CanonicalLogicalType::Int64 => "BIGINT".into(),
        CanonicalLogicalType::UInt64 => "BIGINT UNSIGNED".into(),
        CanonicalLogicalType::Int128 => "DECIMAL(39, 0)".into(),
        CanonicalLogicalType::Float32 => "FLOAT".into(),
        CanonicalLogicalType::Float64 => "DOUBLE".into(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > 65 || *scale > 30 || *scale > *precision {
                "VARCHAR(128)".into()
            } else {
                format!("DECIMAL({}, {})", precision, scale)
            }
        }
        CanonicalLogicalType::Char { max_chars } => {
            format!("CHAR({})", (*max_chars).clamp(1, 255))
        }
        CanonicalLogicalType::Varchar { max_chars } => {
            if is_key_col {
                format!("VARCHAR({})", (*max_chars).clamp(1, 512))
            } else if *max_chars <= MYSQL_SAFE_VARCHAR_CHARS {
                format!("VARCHAR({})", (*max_chars).max(1))
            } else {
                "MEDIUMTEXT".into()
            }
        }
        CanonicalLogicalType::Date => "DATE".into(),
        CanonicalLogicalType::Time { precision } => {
            if *precision > 0 {
                format!("TIME({})", (*precision).min(6))
            } else {
                "TIME".into()
            }
        }
        CanonicalLogicalType::Timestamp { precision, .. } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(6);
            if fsp > 0 {
                format!("DATETIME({})", fsp)
            } else {
                "DATETIME".into()
            }
        }
        CanonicalLogicalType::Binary => {
            if is_key_col {
                "VARBINARY(512)".into()
            } else {
                "LONGBLOB".into()
            }
        }
        CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => {
            if is_key_col {
                "VARCHAR(512)".into()
            } else {
                "JSON".into()
            }
        }
        CanonicalLogicalType::String => {
            if is_key_col {
                "VARCHAR(512)".into()
            } else {
                "LONGTEXT".into()
            }
        }
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: true,
    }
}

fn canonical_to_postgres(
    canonical: &CanonicalLogicalType,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "BOOLEAN".into(),
        CanonicalLogicalType::Int8 | CanonicalLogicalType::UInt8 | CanonicalLogicalType::Int16 => {
            "SMALLINT".into()
        }
        CanonicalLogicalType::UInt16 | CanonicalLogicalType::Int32 => "INTEGER".into(),
        CanonicalLogicalType::UInt32 | CanonicalLogicalType::Int64 => "BIGINT".into(),
        CanonicalLogicalType::UInt64 => "NUMERIC(20, 0)".into(),
        CanonicalLogicalType::Int128 => "NUMERIC(39, 0)".into(),
        CanonicalLogicalType::Float32 => "REAL".into(),
        CanonicalLogicalType::Float64 => "DOUBLE PRECISION".into(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 {
                "NUMERIC".into()
            } else {
                format!("NUMERIC({}, {})", (*precision).clamp(1, 1000), scale)
            }
        }
        CanonicalLogicalType::Char { max_chars } => format!("CHAR({})", (*max_chars).max(1)),
        CanonicalLogicalType::Varchar { max_chars } => {
            if *max_chars <= 65_535 {
                format!("VARCHAR({})", (*max_chars).max(1))
            } else {
                "TEXT".into()
            }
        }
        CanonicalLogicalType::Date => "DATE".into(),
        CanonicalLogicalType::Time { precision } => {
            if *precision > 0 {
                format!("TIME({})", (*precision).min(6))
            } else {
                "TIME".into()
            }
        }
        CanonicalLogicalType::Timestamp { precision, with_tz } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(6);
            let base = if *with_tz { "TIMESTAMPTZ" } else { "TIMESTAMP" };
            if fsp > 0 {
                format!("{}({})", base, fsp)
            } else {
                base.into()
            }
        }
        CanonicalLogicalType::Binary => "BYTEA".into(),
        CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => "JSONB".into(),
        CanonicalLogicalType::String => "TEXT".into(),
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: true,
    }
}

fn canonical_to_es(canonical: &CanonicalLogicalType, is_key_col: bool) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "boolean",
        CanonicalLogicalType::Int8 => "byte",
        CanonicalLogicalType::UInt8 | CanonicalLogicalType::Int16 => "short",
        CanonicalLogicalType::UInt16 | CanonicalLogicalType::Int32 => "integer",
        CanonicalLogicalType::UInt32 | CanonicalLogicalType::Int64 => "long",
        CanonicalLogicalType::UInt64 | CanonicalLogicalType::Int128 => "keyword",
        CanonicalLogicalType::Float32 => "float",
        CanonicalLogicalType::Float64 | CanonicalLogicalType::Decimal { .. } => "double",
        CanonicalLogicalType::Date | CanonicalLogicalType::Timestamp { .. } => "date",
        CanonicalLogicalType::Binary => "binary",
        CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => "object",
        CanonicalLogicalType::Char { .. } | CanonicalLogicalType::Varchar { .. } => "keyword",
        CanonicalLogicalType::Time { .. } | CanonicalLogicalType::String => {
            if is_key_col {
                "keyword"
            } else {
                "text"
            }
        }
    };
    MappedType {
        sql_type: sql.into(),
        doris_key_eligible: true,
        doris_default_eligible: false,
    }
}

fn canonical_to_logical(canonical: &CanonicalLogicalType) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "boolean",
        CanonicalLogicalType::Int8 | CanonicalLogicalType::Int16 | CanonicalLogicalType::Int32 => {
            "int"
        }
        CanonicalLogicalType::UInt8
        | CanonicalLogicalType::UInt16
        | CanonicalLogicalType::UInt32
        | CanonicalLogicalType::Int64
        | CanonicalLogicalType::UInt64
        | CanonicalLogicalType::Int128 => "bigint",
        CanonicalLogicalType::Float32 | CanonicalLogicalType::Float64 => "double",
        CanonicalLogicalType::Decimal { .. } => "decimal",
        CanonicalLogicalType::Date => "date",
        CanonicalLogicalType::Time { .. } => "time",
        CanonicalLogicalType::Timestamp { .. } => "timestamp",
        CanonicalLogicalType::Binary => "binary",
        CanonicalLogicalType::Array => "array",
        CanonicalLogicalType::Json | CanonicalLogicalType::Map | CanonicalLogicalType::Struct => {
            "json"
        }
        CanonicalLogicalType::Char { .. }
        | CanonicalLogicalType::Varchar { .. }
        | CanonicalLogicalType::String => "string",
    };
    MappedType {
        sql_type: sql.into(),
        doris_key_eligible: true,
        doris_default_eligible: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapper::map_column_type;

    #[test]
    fn canonical_2n_maps_es_pg_mongo_kafka_to_doris_and_postgres() {
        let es_kw = ColumnSchema::from_raw_type("order_id", "keyword");
        assert_eq!(
            map_column_type(EngineType::Elasticsearch, EngineType::Doris, &es_kw, true, None)
                .sql_type,
            "VARCHAR(1024)"
        );

        let es_dt = ColumnSchema::from_raw_type("created_at", "date");
        assert_eq!(
            map_column_type(EngineType::Elasticsearch, EngineType::Doris, &es_dt, false, None)
                .sql_type,
            "DATETIME(3)"
        );

        let pg_jsonb = ColumnSchema::from_raw_type("payload", "jsonb");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_jsonb, false, None)
                .sql_type,
            "STRING"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_jsonb, false, None)
                .sql_type,
            "JSON"
        );

        let mongo_oid = ColumnSchema::from_raw_type("_id", "objectId");
        assert_eq!(
            map_column_type(EngineType::Mongodb, EngineType::Doris, &mongo_oid, true, None)
                .sql_type,
            "VARCHAR(256)"
        );

        let mysql_bigint = ColumnSchema::from_raw_type("id", "bigint unsigned");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Postgres, &mysql_bigint, true, None)
                .sql_type,
            "NUMERIC(20, 0)"
        );
        assert_eq!(
            map_column_type(
                EngineType::Mysql,
                EngineType::Elasticsearch,
                &mysql_bigint,
                true,
                None
            )
            .sql_type,
            "keyword"
        );
    }

    #[test]
    fn postgres_unconstrained_numeric_and_scale_gt_precision_map_safely_without_illegal_ddl() {
        // 1. Unconstrained PG NUMERIC must NOT silently narrow to DECIMALV3(18, 4) / DECIMAL(18, 4)
        let pg_unconstrained = ColumnSchema::from_raw_type("amount", "numeric");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_unconstrained, false, None)
                .sql_type,
            "STRING"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_unconstrained, true, None)
                .sql_type,
            "VARCHAR(128)"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_unconstrained, false, None)
                .sql_type,
            "VARCHAR(128)"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Postgres, &pg_unconstrained, false, None)
                .sql_type,
            "NUMERIC"
        );

        // 2. PG NUMERIC(3, 5) (scale > precision, legal in PG 15+) must NOT emit illegal DECIMALV3(3, 5) / DECIMAL(3, 5)
        let pg_s_gt_p = ColumnSchema::from_raw_type("rate", "numeric(3, 5)");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_s_gt_p, false, None)
                .sql_type,
            "STRING"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_s_gt_p, true, None)
                .sql_type,
            "VARCHAR(128)"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_s_gt_p, false, None)
                .sql_type,
            "VARCHAR(128)"
        );

        // 3. Explicit precision=0 sentinel also falls back safely
        let zero_dec = CanonicalLogicalType::Decimal {
            precision: 0,
            scale: 2,
        };
        assert_eq!(
            from_canonical(EngineType::Doris, &zero_dec, false, None).sql_type,
            "STRING"
        );
        assert_eq!(
            from_canonical(EngineType::Mysql, &zero_dec, false, None).sql_type,
            "VARCHAR(128)"
        );

        // 4. Constrained PG NUMERIC(10) has scale=0 (NOT 4), and NUMERIC(20, 6) maps cleanly
        let pg_int_num = ColumnSchema::from_raw_type("cnt", "numeric(10)");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_int_num, false, None)
                .sql_type,
            "DECIMALV3(10, 0)"
        );
        let pg_fixed = ColumnSchema::from_raw_type("price", "numeric(20, 6)");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_fixed, false, None)
                .sql_type,
            "DECIMALV3(20, 6)"
        );
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_fixed, false, None)
                .sql_type,
            "DECIMAL(20, 6)"
        );
    }
}
