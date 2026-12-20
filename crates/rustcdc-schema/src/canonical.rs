use crate::mapper::{
    MappedType, DORIS_CHAR_MAX_BYTES, DORIS_DECIMAL_MAX_PRECISION, DORIS_VARCHAR_MAX_BYTES,
    MYSQL_SAFE_VARCHAR_CHARS, DORIS_UTF8MB4_LENGTH_MULTIPLIER,
};
use crate::types::{parse_sql_type, ColumnSchema};
use rustcdc_protocol::EngineType;

fn sat_u32(v: &u64) -> u32 {
    u32::try_from(*v).unwrap_or(u32::MAX)
}

fn sat_u8(v: &u64) -> u8 {
    u8::try_from(*v).unwrap_or(u8::MAX)
}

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
        EngineType::Postgres | EngineType::Kingbase => pg_to_canonical(&dt, &raw_lower, col, &parsed),
        EngineType::Rustsql => rustsql_to_canonical(&dt, &raw_lower, col, &parsed),
        EngineType::Elasticsearch => es_to_canonical(&dt),
        EngineType::Mongodb => mongo_to_canonical(&dt),
        EngineType::Clickhouse => clickhouse_to_canonical(&dt, &raw_lower, col),
        EngineType::Snowflake => snowflake_to_canonical(&dt, &raw_lower, col, &parsed),
        EngineType::Sqlserver => sqlserver_to_canonical(&dt, &raw_lower, col, &parsed),
        EngineType::Mysql | EngineType::Oceanbase | EngineType::Doris => {
            sql_to_canonical(&dt, is_unsigned, col, &parsed)
        }
        EngineType::Kafka
        | EngineType::Cos
        | EngineType::Hdfs
        | EngineType::Redis
        | EngineType::Stream
        | EngineType::File => {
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
        // MySQL MEDIUMINT UNSIGNED max is 16,777,215 (24-bit), which fits cleanly in signed Int32.
        "mediumint" | "int3" => CanonicalLogicalType::Int32,
        "int" | "integer" | "int4" => {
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
        "double" | "double precision" | "real" | "float8" => CanonicalLogicalType::Float64,
        "decimal" | "decimalv2" | "decimalv3" | "numeric" | "dec" | "fixed" => {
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
        "varchar" | "nvarchar" | "character varying" | "char varying" => {
            if crate::mapper::is_unbounded_star_varchar(&col.raw_column_type) {
                CanonicalLogicalType::String
            } else {
                CanonicalLogicalType::Varchar {
                    max_chars: col
                        .char_max_len
                        .or_else(|| parsed.args.first().copied())
                        .unwrap_or(255)
                        .max(1),
                }
            }
        }
        "date" | "datev2" => CanonicalLogicalType::Date,
        "time" | "time with time zone" | "time without time zone" => CanonicalLogicalType::Time {
            precision: col
                .datetime_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(0)
                .min(6),
        },
        "datetime"
        | "datetimev2"
        | "timestamp"
        | "timestamp with time zone"
        | "timestamp without time zone" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(0)
                .min(6),
            with_tz: matches!(dt, "timestamp" | "timestamp with time zone"),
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
    if raw_lower.contains("timestamp with time zone")
        || dt == "timestamptz"
        || dt == "timestamp with time zone"
        || parsed.base_type == "timestamp with time zone"
    {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(6)
                .min(6),
            with_tz: true,
        };
    }
    if raw_lower.contains("timestamp without time zone")
        || dt == "timestamp"
        || dt == "timestamp without time zone"
        || parsed.base_type == "timestamp without time zone"
    {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(6)
                .min(6),
            with_tz: false,
        };
    }
    if raw_lower.contains("time with time zone")
        || raw_lower.contains("time without time zone")
        || matches!(
            parsed.base_type.as_str(),
            "time with time zone" | "time without time zone"
        )
    {
        return CanonicalLogicalType::Time {
            precision: col
                .datetime_precision
                .or_else(|| {
                    parsed
                        .args
                        .first()
                        .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                })
                .unwrap_or(0)
                .min(6),
        };
    }
    if raw_lower.contains("double precision")
        || dt == "double precision"
        || parsed.base_type == "double precision"
    {
        return CanonicalLogicalType::Float64;
    }
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "tinyint" | "int1" => CanonicalLogicalType::Int8,
        "int2" | "smallint" | "smallserial" => CanonicalLogicalType::Int16,
        "int4" | "integer" | "int" | "serial" => CanonicalLogicalType::Int32,
        "int8" | "bigint" | "bigserial" => CanonicalLogicalType::Int64,
        "float4" | "real" => CanonicalLogicalType::Float32,
        "float8" | "double" => CanonicalLogicalType::Float64,
        "money" => CanonicalLogicalType::Decimal {
            precision: 19,
            scale: 2,
        },
        "numeric" | "decimal" | "number" => {
            let prec = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(sat_u32));
            match prec {
                Some(p) => {
                    let s = col
                        .numeric_scale
                        .or_else(|| parsed.args.get(1).map(sat_u32))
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
        "bpchar" | "char" | "character" | "nchar" => CanonicalLogicalType::Char {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1),
        },
        "varchar" | "varchar2" | "nvarchar" | "nvarchar2" | "character varying" | "char varying" => match col
            .char_max_len
            .or_else(|| parsed.args.first().copied())
        {
            Some(n) if n > 0 => CanonicalLogicalType::Varchar { max_chars: n },
            _ => CanonicalLogicalType::String,
        },
        "uuid" => CanonicalLogicalType::Varchar { max_chars: 36 },
        "inet" | "cidr" | "macaddr" | "macaddr8" => CanonicalLogicalType::Varchar { max_chars: 64 },
        "date" => CanonicalLogicalType::Date,
        "datetime" => CanonicalLogicalType::Timestamp {
            precision: col.datetime_precision.unwrap_or(6).min(6),
            with_tz: false,
        },
        "time" | "timetz" | "time with time zone" | "time without time zone" => {
            CanonicalLogicalType::Time {
                precision: col
                    .datetime_precision
                    .or_else(|| {
                        parsed
                            .args
                            .first()
                            .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
                    })
                    .unwrap_or(0)
                    .min(6),
            }
        }
        "json" | "jsonb" => CanonicalLogicalType::Json,
        "bytea" | "blob" | "raw" | "bfile" => CanonicalLogicalType::Binary,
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

fn unwrap_clickhouse_wrapper(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    loop {
        let lower = s.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("nullable(").and_then(|_| {
            s.get(9..s.len().saturating_sub(1))
        }) {
            if s.ends_with(')') {
                s = rest.trim().to_string();
                continue;
            }
        }
        if let Some(rest) = lower.strip_prefix("lowcardinality(").and_then(|_| {
            s.get(15..s.len().saturating_sub(1))
        }) {
            if s.ends_with(')') {
                s = rest.trim().to_string();
                continue;
            }
        }
        break;
    }
    s
}

fn clickhouse_to_canonical(
    dt: &str,
    raw_lower: &str,
    col: &ColumnSchema,
) -> CanonicalLogicalType {
    let eff = unwrap_clickhouse_wrapper(if !raw_lower.is_empty() { raw_lower } else { dt });
    let eff_lower = eff.to_ascii_lowercase();
    let parsed = parse_sql_type(&eff_lower);
    let base = parsed.base_type.as_str();
    match base {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "int8" => CanonicalLogicalType::Int8,
        "int16" => CanonicalLogicalType::Int16,
        "int32" => CanonicalLogicalType::Int32,
        "int64" => CanonicalLogicalType::Int64,
        "int128" => CanonicalLogicalType::Int128,
        "uint8" => CanonicalLogicalType::UInt8,
        "uint16" => CanonicalLogicalType::UInt16,
        "uint32" => CanonicalLogicalType::UInt32,
        "uint64" => CanonicalLogicalType::UInt64,
        // Avoid silently narrowing ClickHouse 128-bit unsigned or 256-bit integers into UInt64/Int128.
        "int256" | "uint128" | "uint256" => CanonicalLogicalType::String,
        "float32" => CanonicalLogicalType::Float32,
        "float64" => CanonicalLogicalType::Float64,
        "decimal" | "decimal32" | "decimal64" | "decimal128" | "decimal256" => {
            let (default_p, p_idx, s_idx) = match base {
                "decimal32" => (9, None, Some(0)),
                "decimal64" => (18, None, Some(0)),
                "decimal128" => (38, None, Some(0)),
                "decimal256" => (76, None, Some(0)),
                _ => (18, Some(0), Some(1)),
            };
            let p = col
                .numeric_precision
                .or_else(|| {
                    p_idx
                        .and_then(|i| parsed.args.get(i))
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(default_p);
            let s = col
                .numeric_scale
                .or_else(|| {
                    s_idx
                        .and_then(|i| parsed.args.get(i))
                        .map(|v| u32::try_from(*v).unwrap_or(u32::MAX))
                })
                .unwrap_or(0);
            CanonicalLogicalType::Decimal {
                precision: p,
                scale: s,
            }
        }
        "date" | "date32" => CanonicalLogicalType::Date,
        "datetime" => CanonicalLogicalType::Timestamp {
            precision: 0,
            with_tz: eff_lower.contains('\''),
        },
        "datetime64" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(3)
                .min(6),
            with_tz: eff_lower.contains('\''),
        },
        "uuid" => CanonicalLogicalType::Varchar { max_chars: 36 },
        "fixedstring" => CanonicalLogicalType::Char {
            max_chars: parsed.args.first().copied().unwrap_or(16).max(1),
        },
        "array" => CanonicalLogicalType::Array,
        "map" => CanonicalLogicalType::Map,
        "tuple" => CanonicalLogicalType::Struct,
        "json" | "object" => CanonicalLogicalType::Json,
        _ => CanonicalLogicalType::String,
    }
}

fn snowflake_to_canonical(
    dt: &str,
    raw_lower: &str,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    let base = if !dt.is_empty() {
        dt
    } else {
        parsed.base_type.as_str()
    };
    if raw_lower.starts_with("timestamp_tz")
        || raw_lower.starts_with("timestamp_ltz")
        || base == "timestamp_tz"
        || base == "timestamp_ltz"
        || base == "timestamptz"
        || raw_lower.contains("with time zone")
        || raw_lower.contains("with local time zone")
    {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(6)
                .min(6),
            with_tz: true,
        };
    }
    if raw_lower.starts_with("timestamp_ntz")
        || base == "timestamp_ntz"
        || base == "timestamp"
        || base == "datetime"
    {
        return CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(6)
                .min(6),
            with_tz: false,
        };
    }
    match base {
        "boolean" | "bool" => CanonicalLogicalType::Boolean,
        "tinyint" | "byteint" => CanonicalLogicalType::Int8,
        "smallint" => CanonicalLogicalType::Int16,
        "int" | "integer" => CanonicalLogicalType::Int32,
        "bigint" => CanonicalLogicalType::Int64,
        "float" | "float4" => CanonicalLogicalType::Float32,
        "double" | "double precision" | "float8" | "real" => CanonicalLogicalType::Float64,
        "number" | "decimal" | "numeric" | "fixed" => {
            let p = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(sat_u32))
                .unwrap_or(38);
            let s = col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(sat_u32))
                .unwrap_or(0);
            if s == 0 && p <= 9 {
                CanonicalLogicalType::Int32
            } else if s == 0 && p <= 18 {
                CanonicalLogicalType::Int64
            } else {
                CanonicalLogicalType::Decimal {
                    precision: p,
                    scale: s,
                }
            }
        }
        "date" => CanonicalLogicalType::Date,
        "time" => CanonicalLogicalType::Time {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(0)
                .min(6),
        },
        "binary" | "varbinary" => CanonicalLogicalType::Binary,
        "variant" | "object" => CanonicalLogicalType::Json,
        "array" => CanonicalLogicalType::Array,
        "char" | "character" | "nchar" => CanonicalLogicalType::Char {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1),
        },
        "varchar" | "nvarchar" | "nvarchar2" | "char varying" | "character varying" => {
            match col.char_max_len.or_else(|| parsed.args.first().copied()) {
                Some(n) if n > 0 && n <= 65_535 => CanonicalLogicalType::Varchar { max_chars: n },
                _ => CanonicalLogicalType::String,
            }
        }
        _ => CanonicalLogicalType::String,
    }
}

fn sqlserver_to_canonical(
    dt: &str,
    raw_lower: &str,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    let base = if !dt.is_empty() {
        dt
    } else {
        parsed.base_type.as_str()
    };
    match base {
        "bit" => CanonicalLogicalType::Boolean,
        // SQL Server TINYINT is strictly unsigned 0..255 (never signed Int8).
        "tinyint" => CanonicalLogicalType::UInt8,
        "smallint" => CanonicalLogicalType::Int16,
        "int" | "integer" => CanonicalLogicalType::Int32,
        "bigint" => CanonicalLogicalType::Int64,
        "real" => CanonicalLogicalType::Float32,
        "float" => CanonicalLogicalType::Float64,
        "money" => CanonicalLogicalType::Decimal {
            precision: 19,
            scale: 4,
        },
        "smallmoney" => CanonicalLogicalType::Decimal {
            precision: 10,
            scale: 4,
        },
        "decimal" | "numeric" => {
            let p = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(sat_u32))
                .unwrap_or(18);
            let s = col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(sat_u32))
                .unwrap_or(0);
            CanonicalLogicalType::Decimal {
                precision: p,
                scale: s,
            }
        }
        "char" | "nchar" => CanonicalLogicalType::Char {
            max_chars: col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(1)
                .max(1),
        },
        "varchar" | "nvarchar" => {
            if raw_lower.contains("(max)") {
                CanonicalLogicalType::String
            } else {
                match col.char_max_len.or_else(|| parsed.args.first().copied()) {
                    Some(n) if n > 0 && n <= 8000 => CanonicalLogicalType::Varchar { max_chars: n },
                    _ => CanonicalLogicalType::String,
                }
            }
        }
        "uniqueidentifier" => CanonicalLogicalType::Varchar { max_chars: 36 },
        "date" => CanonicalLogicalType::Date,
        "time" => CanonicalLogicalType::Time {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(7)
                .min(7),
        },
        "smalldatetime" => CanonicalLogicalType::Timestamp {
            precision: 0,
            with_tz: false,
        },
        "datetime" => CanonicalLogicalType::Timestamp {
            precision: 3,
            with_tz: false,
        },
        "datetime2" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(7)
                .min(7),
            with_tz: false,
        },
        "datetimeoffset" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(7)
                .min(7),
            with_tz: true,
        },
        // SQL Server `timestamp` is a synonym for 8-byte binary `rowversion`, NOT a datetime!
        "binary" | "varbinary" | "image" | "rowversion" | "timestamp" => {
            CanonicalLogicalType::Binary
        }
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
                .or_else(|| parsed.args.first().map(sat_u32))
                .unwrap_or(18),
            scale: col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(sat_u32))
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
        EngineType::Mysql | EngineType::Oceanbase => {
            canonical_to_mysql(canonical, is_key_col, ts_prec_override)
        }
        EngineType::Postgres | EngineType::Kingbase => {
            canonical_to_postgres(canonical, ts_prec_override)
        }
        EngineType::Rustsql => canonical_to_rustsql(canonical),
        EngineType::Sqlserver => canonical_to_sqlserver(canonical, is_key_col, ts_prec_override),
        EngineType::Clickhouse => canonical_to_clickhouse(canonical, ts_prec_override),
        EngineType::Snowflake => canonical_to_snowflake(canonical, ts_prec_override),
        EngineType::Elasticsearch => canonical_to_es(canonical, is_key_col),
        EngineType::Kafka
        | EngineType::Cos
        | EngineType::Hdfs
        | EngineType::Mongodb
        | EngineType::Redis
        | EngineType::Stream
        | EngineType::File => canonical_to_logical(canonical),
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
            if scaled <= DORIS_CHAR_MAX_BYTES {
                MappedType {
                    sql_type: format!("CHAR({})", scaled),
                    doris_key_eligible: true,
                    doris_default_eligible: true,
                }
            } else if scaled <= DORIS_VARCHAR_MAX_BYTES {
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
            if *max_chars <= 255 {
                format!("CHAR({})", (*max_chars).max(1))
            } else if is_key_col {
                format!("VARCHAR({})", (*max_chars).clamp(1, 512))
            } else if *max_chars <= MYSQL_SAFE_VARCHAR_CHARS {
                format!("VARCHAR({})", *max_chars)
            } else {
                "MEDIUMTEXT".into()
            }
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
            if *precision == 0 || *precision > 1000 || *scale > 1000 || *scale > *precision {
                "NUMERIC".into()
            } else {
                format!("NUMERIC({}, {})", precision, scale)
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

fn canonical_to_sqlserver(
    canonical: &CanonicalLogicalType,
    is_key_col: bool,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "BIT".into(),
        CanonicalLogicalType::Int8 => "SMALLINT".into(),
        CanonicalLogicalType::UInt8 => "TINYINT".into(),
        CanonicalLogicalType::Int16 => "SMALLINT".into(),
        CanonicalLogicalType::UInt16 | CanonicalLogicalType::Int32 => "INT".into(),
        CanonicalLogicalType::UInt32 | CanonicalLogicalType::Int64 => "BIGINT".into(),
        CanonicalLogicalType::UInt64 => "DECIMAL(20, 0)".into(),
        // SQL Server caps DECIMAL at 38 digits, whereas signed i128 requires 39 digits.
        CanonicalLogicalType::Int128 => "NVARCHAR(64)".into(),
        CanonicalLogicalType::Float32 => "REAL".into(),
        CanonicalLogicalType::Float64 => "FLOAT".into(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > 38 || *scale > *precision {
                "NVARCHAR(128)".into()
            } else {
                format!("DECIMAL({}, {})", precision, scale)
            }
        }
        CanonicalLogicalType::Char { max_chars } => {
            // SQL Server NCHAR max is 4000 chars (8000 bytes).
            if is_key_col {
                format!("NCHAR({})", (*max_chars).clamp(1, 450))
            } else if *max_chars <= 4000 {
                format!("NCHAR({})", (*max_chars).max(1))
            } else {
                "NVARCHAR(MAX)".into()
            }
        }
        CanonicalLogicalType::Varchar { max_chars } => {
            // SQL Server clustered index key limit is 900 bytes (450 UTF-16 chars); NVARCHAR max is 4000.
            if is_key_col {
                format!("NVARCHAR({})", (*max_chars).clamp(1, 450))
            } else if *max_chars <= 4000 {
                format!("NVARCHAR({})", (*max_chars).max(1))
            } else {
                "NVARCHAR(MAX)".into()
            }
        }
        CanonicalLogicalType::Date => "DATE".into(),
        CanonicalLogicalType::Time { precision } => {
            format!("TIME({})", (*precision).min(7))
        }
        CanonicalLogicalType::Timestamp { precision, with_tz } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(7);
            if *with_tz {
                format!("DATETIMEOFFSET({})", fsp)
            } else {
                format!("DATETIME2({})", fsp)
            }
        }
        CanonicalLogicalType::Binary => {
            if is_key_col {
                "VARBINARY(450)".into()
            } else {
                "VARBINARY(MAX)".into()
            }
        }
        CanonicalLogicalType::String
        | CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => {
            if is_key_col {
                "NVARCHAR(450)".into()
            } else {
                "NVARCHAR(MAX)".into()
            }
        }
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: true,
    }
}

fn canonical_to_clickhouse(
    canonical: &CanonicalLogicalType,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "Bool".into(),
        CanonicalLogicalType::Int8 => "Int8".into(),
        CanonicalLogicalType::Int16 => "Int16".into(),
        CanonicalLogicalType::Int32 => "Int32".into(),
        CanonicalLogicalType::Int64 => "Int64".into(),
        CanonicalLogicalType::Int128 => "Int128".into(),
        CanonicalLogicalType::UInt8 => "UInt8".into(),
        CanonicalLogicalType::UInt16 => "UInt16".into(),
        CanonicalLogicalType::UInt32 => "UInt32".into(),
        CanonicalLogicalType::UInt64 => "UInt64".into(),
        CanonicalLogicalType::Float32 => "Float32".into(),
        CanonicalLogicalType::Float64 => "Float64".into(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > 38 || *scale > *precision {
                "String".into()
            } else {
                format!("Decimal({}, {})", precision, scale)
            }
        }
        CanonicalLogicalType::Date => "Date32".into(),
        CanonicalLogicalType::Timestamp { precision, .. } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(6);
            if fsp > 0 {
                format!("DateTime64({})", fsp)
            } else {
                "DateTime".into()
            }
        }
        CanonicalLogicalType::Char { .. }
        | CanonicalLogicalType::Varchar { .. }
        | CanonicalLogicalType::Time { .. }
        | CanonicalLogicalType::String
        | CanonicalLogicalType::Binary
        | CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => "String".into(),
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: false,
    }
}

fn canonical_to_snowflake(
    canonical: &CanonicalLogicalType,
    ts_prec_override: Option<u8>,
) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "BOOLEAN".into(),
        CanonicalLogicalType::Int8 | CanonicalLogicalType::UInt8 => "NUMBER(5, 0)".into(),
        CanonicalLogicalType::Int16 | CanonicalLogicalType::UInt16 => "NUMBER(10, 0)".into(),
        CanonicalLogicalType::Int32 | CanonicalLogicalType::UInt32 => "NUMBER(18, 0)".into(),
        CanonicalLogicalType::Int64 | CanonicalLogicalType::UInt64 => "NUMBER(38, 0)".into(),
        // Snowflake caps NUMBER at 38 digits, whereas signed i128 requires 39 digits.
        CanonicalLogicalType::Int128 => "VARCHAR(64)".into(),
        CanonicalLogicalType::Float32 | CanonicalLogicalType::Float64 => "DOUBLE".into(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > 38 || *scale > *precision {
                "VARCHAR".into()
            } else {
                format!("NUMBER({}, {})", precision, scale)
            }
        }
        CanonicalLogicalType::Char { max_chars } => {
            format!("VARCHAR({})", (*max_chars).clamp(1, 16_777_216))
        }
        CanonicalLogicalType::Varchar { max_chars } => {
            format!("VARCHAR({})", (*max_chars).clamp(1, 16_777_216))
        }
        CanonicalLogicalType::Date => "DATE".into(),
        CanonicalLogicalType::Time { precision } => {
            format!("TIME({})", (*precision).min(6))
        }
        CanonicalLogicalType::Timestamp { precision, with_tz } => {
            let fsp = ts_prec_override.unwrap_or(*precision).min(6);
            if *with_tz {
                format!("TIMESTAMP_TZ({})", fsp)
            } else {
                format!("TIMESTAMP_NTZ({})", fsp)
            }
        }
        CanonicalLogicalType::Binary => "BINARY".into(),
        CanonicalLogicalType::Json | CanonicalLogicalType::Map | CanonicalLogicalType::Struct => {
            "VARIANT".into()
        }
        CanonicalLogicalType::Array => "ARRAY".into(),
        CanonicalLogicalType::String => "VARCHAR".into(),
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: false,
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

fn rustsql_to_canonical(
    dt: &str,
    raw_lower: &str,
    col: &ColumnSchema,
    parsed: &crate::types::ParsedSqlType,
) -> CanonicalLogicalType {
    if raw_lower.is_empty() && dt.is_empty() {
        return CanonicalLogicalType::String;
    }
    match dt {
        "bool" | "boolean" => CanonicalLogicalType::Boolean,
        "tinyint" | "int1" => CanonicalLogicalType::Int8,
        "smallint" | "int2" => CanonicalLogicalType::Int16,
        "mediumint" | "int" | "int4" => CanonicalLogicalType::Int32,
        "integer" | "bigint" | "int8" => CanonicalLogicalType::Int64,
        "real" | "float" | "float4" => CanonicalLogicalType::Float64,
        "double" | "float8" | "double precision" => CanonicalLogicalType::Float64,
        "decimal" | "numeric" | "dec" | "fixed" => {
            let p = col
                .numeric_precision
                .or_else(|| parsed.args.first().map(sat_u32))
                .unwrap_or(0);
            let s = col
                .numeric_scale
                .or_else(|| parsed.args.get(1).map(sat_u32))
                .unwrap_or(0);
            if p > 0 {
                CanonicalLogicalType::Decimal {
                    precision: p,
                    scale: s,
                }
            } else {
                CanonicalLogicalType::Float64
            }
        }
        "date" => CanonicalLogicalType::Date,
        "time" => CanonicalLogicalType::Time { precision: 0 },
        "datetime" | "timestamp" => CanonicalLogicalType::Timestamp {
            precision: col
                .datetime_precision
                .or_else(|| parsed.args.first().map(sat_u8))
                .unwrap_or(0)
                .min(6),
            with_tz: false,
        },
        "blob" | "binary" | "varbinary" | "bytea" => CanonicalLogicalType::Binary,
        "json" | "jsonb" => CanonicalLogicalType::Json,
        "char" | "character" | "nchar" | "native character" => {
            let len = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(0);
            if len > 0 {
                CanonicalLogicalType::Char { max_chars: len }
            } else {
                CanonicalLogicalType::String
            }
        }
        "varchar" | "nvarchar" | "varying character" | "character varying" => {
            let len = col
                .char_max_len
                .or_else(|| parsed.args.first().copied())
                .unwrap_or(0);
            if len > 0 {
                CanonicalLogicalType::Varchar { max_chars: len }
            } else {
                CanonicalLogicalType::String
            }
        }
        "text" | "clob" | "string" | "tinytext" | "mediumtext" | "longtext" => {
            CanonicalLogicalType::String
        }
        _ => {
            // Follow SQLite 3.1 column affinity fallback rules for uncommon declared types
            if raw_lower.contains("int") {
                CanonicalLogicalType::Int64
            } else if raw_lower.contains("char")
                || raw_lower.contains("clob")
                || raw_lower.contains("text")
            {
                CanonicalLogicalType::String
            } else if raw_lower.contains("blob") {
                CanonicalLogicalType::Binary
            } else if raw_lower.contains("real")
                || raw_lower.contains("floa")
                || raw_lower.contains("doub")
            {
                CanonicalLogicalType::Float64
            } else {
                CanonicalLogicalType::String
            }
        }
    }
}

fn canonical_to_rustsql(canonical: &CanonicalLogicalType) -> MappedType {
    let sql = match canonical {
        CanonicalLogicalType::Boolean => "BOOLEAN".to_string(),
        CanonicalLogicalType::Int8
        | CanonicalLogicalType::Int16
        | CanonicalLogicalType::Int32
        | CanonicalLogicalType::Int64
        | CanonicalLogicalType::UInt8
        | CanonicalLogicalType::UInt16
        | CanonicalLogicalType::UInt32 => "INTEGER".to_string(),
        // SQLite INTEGER is signed 64-bit; preserve full precision for UInt64/Int128 via TEXT.
        CanonicalLogicalType::UInt64 | CanonicalLogicalType::Int128 => "TEXT".to_string(),
        CanonicalLogicalType::Float32 | CanonicalLogicalType::Float64 => "REAL".to_string(),
        CanonicalLogicalType::Decimal { precision, scale } => {
            if *precision > 0 && *precision <= 15 && *scale <= *precision {
                format!("DECIMAL({},{})", precision, scale)
            } else {
                "TEXT".to_string()
            }
        }
        CanonicalLogicalType::Char { max_chars } if *max_chars > 0 && *max_chars <= 65_535 => {
            format!("VARCHAR({})", max_chars)
        }
        CanonicalLogicalType::Varchar { max_chars } if *max_chars > 0 && *max_chars <= 65_535 => {
            format!("VARCHAR({})", max_chars)
        }
        CanonicalLogicalType::Char { .. }
        | CanonicalLogicalType::Varchar { .. }
        | CanonicalLogicalType::String => "TEXT".to_string(),
        CanonicalLogicalType::Binary => "BLOB".to_string(),
        CanonicalLogicalType::Date => "DATE".to_string(),
        CanonicalLogicalType::Time { .. } => "TIME".to_string(),
        CanonicalLogicalType::Timestamp { .. } => "DATETIME".to_string(),
        CanonicalLogicalType::Json
        | CanonicalLogicalType::Array
        | CanonicalLogicalType::Map
        | CanonicalLogicalType::Struct => "JSON".to_string(),
    };
    MappedType {
        sql_type: sql,
        doris_key_eligible: true,
        doris_default_eligible: true,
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

    #[test]
    fn clickhouse_snowflake_and_hdfs_canonical_roundtrips_work() {
        let ch_nullable = ColumnSchema::from_raw_type("price", "Nullable(Decimal(18, 4))");
        assert_eq!(
            map_column_type(EngineType::Clickhouse, EngineType::Postgres, &ch_nullable, false, None)
                .sql_type,
            "NUMERIC(18, 4)"
        );
        let ch_lowcard = ColumnSchema::from_raw_type("dt", "LowCardinality(DateTime64(3, 'UTC'))");
        assert_eq!(
            map_column_type(EngineType::Clickhouse, EngineType::Snowflake, &ch_lowcard, false, None)
                .sql_type,
            "TIMESTAMP_TZ(3)"
        );
        let mysql_id = ColumnSchema::from_raw_type("id", "bigint unsigned");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Clickhouse, &mysql_id, true, None)
                .sql_type,
            "UInt64"
        );
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Snowflake, &mysql_id, true, None)
                .sql_type,
            "NUMBER(38, 0)"
        );
        let sf_variant = ColumnSchema::from_raw_type("meta", "VARIANT");
        assert_eq!(
            map_column_type(EngineType::Snowflake, EngineType::Postgres, &sf_variant, false, None)
                .sql_type,
            "JSONB"
        );
        let hdfs_ts = ColumnSchema::from_raw_type("ts", "timestamp");
        assert_eq!(
            map_column_type(EngineType::Hdfs, EngineType::Clickhouse, &hdfs_ts, false, None)
                .sql_type,
            "DateTime64(3)"
        );
    }

    #[test]
    fn handles_pg_time_with_without_tz_doris_varchar_star_clickhouse_wide_types_and_int128_targets() {
        // 1. PG `time with/without time zone`
        let pg_timetz = ColumnSchema::from_raw_type("t1", "time(4) with time zone");
        assert_eq!(
            to_canonical(EngineType::Postgres, &pg_timetz),
            CanonicalLogicalType::Time { precision: 4 }
        );
        let pg_time_notz = ColumnSchema::from_raw_type("t2", "time without time zone");
        assert_eq!(
            to_canonical(EngineType::Postgres, &pg_time_notz),
            CanonicalLogicalType::Time { precision: 0 }
        );

        // 2. Doris `varchar(*)` maps to CanonicalLogicalType::String
        let d_star = ColumnSchema::from_raw_type("bio", "varchar(*)");
        assert_eq!(
            to_canonical(EngineType::Doris, &d_star),
            CanonicalLogicalType::String
        );

        // 3. ClickHouse `uint128`/`uint256`/`int256` do not silently narrow; `decimal256` defaults to p=76
        for raw in ["UInt128", "UInt256", "Int256", "Nullable(UInt256)"] {
            let col = ColumnSchema::from_raw_type("big", raw);
            assert_eq!(
                to_canonical(EngineType::Clickhouse, &col),
                CanonicalLogicalType::String,
                "raw={}",
                raw
            );
        }
        let ch_i128 = ColumnSchema::from_raw_type("v", "Int128");
        assert_eq!(
            to_canonical(EngineType::Clickhouse, &ch_i128),
            CanonicalLogicalType::Int128
        );
        let ch_d256 = ColumnSchema::from_raw_type("amt", "Decimal256(12)");
        assert_eq!(
            to_canonical(EngineType::Clickhouse, &ch_d256),
            CanonicalLogicalType::Decimal {
                precision: 76,
                scale: 12,
            }
        );

        // 4. Int128 -> NVARCHAR(64) on SQL Server and VARCHAR(64) on Snowflake (since DECIMAL/NUMBER cap at 38)
        assert_eq!(
            from_canonical(EngineType::Sqlserver, &CanonicalLogicalType::Int128, false, None)
                .sql_type,
            "NVARCHAR(64)"
        );
        assert_eq!(
            from_canonical(EngineType::Snowflake, &CanonicalLogicalType::Int128, false, None)
                .sql_type,
            "VARCHAR(64)"
        );

        // 5. MEDIUMINT UNSIGNED fits in Int32 (INTEGER on PG, INT on Doris)
        let med_u = ColumnSchema::from_raw_type("m", "mediumint unsigned");
        assert_eq!(to_canonical(EngineType::Mysql, &med_u), CanonicalLogicalType::Int32);
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Postgres, &med_u, false, None).sql_type,
            "INTEGER"
        );

        // 6. PostgreSQL NUMERIC avoids illegal scale > precision or precision/scale > 1000
        assert_eq!(
            from_canonical(
                EngineType::Postgres,
                &CanonicalLogicalType::Decimal {
                    precision: 3,
                    scale: 5,
                },
                false,
                None
            )
            .sql_type,
            "NUMERIC"
        );
        assert_eq!(
            from_canonical(
                EngineType::Postgres,
                &CanonicalLogicalType::Decimal {
                    precision: 1200,
                    scale: 1001,
                },
                false,
                None
            )
            .sql_type,
            "NUMERIC"
        );

        // 7. Snowflake TIMESTAMP_TZ (via data_type alone) and TIME(3) precision
        let mut sf_tz = ColumnSchema::from_raw_type("ts", "");
        sf_tz.data_type = "TIMESTAMP_TZ".into();
        sf_tz.datetime_precision = Some(6);
        assert_eq!(
            to_canonical(EngineType::Snowflake, &sf_tz),
            CanonicalLogicalType::Timestamp {
                precision: 6,
                with_tz: true,
            }
        );
        let sf_time = ColumnSchema::from_raw_type("tm", "TIME(3)");
        assert_eq!(
            to_canonical(EngineType::Snowflake, &sf_time),
            CanonicalLogicalType::Time { precision: 3 }
        );
    }

    #[test]
    fn canonical_2n_maps_rustsql_bidirectionally_across_all_types() {
        // MySQL -> RustSQL
        let m_int = ColumnSchema::from_raw_type("id", "bigint");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_int, true, None).sql_type,
            "INTEGER"
        );
        let mut m_u64 = ColumnSchema::from_raw_type("big_u", "bigint unsigned");
        m_u64.is_unsigned = true;
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_u64, false, None).sql_type,
            "TEXT"
        );
        let m_dec_safe = ColumnSchema::from_raw_type("price", "decimal(10,2)");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_dec_safe, false, None)
                .sql_type,
            "DECIMAL(10,2)"
        );
        let m_dec_wide = ColumnSchema::from_raw_type("huge_dec", "decimal(30,8)");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_dec_wide, false, None)
                .sql_type,
            "TEXT"
        );
        let m_json = ColumnSchema::from_raw_type("meta", "json");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_json, false, None).sql_type,
            "JSON"
        );
        let m_blob = ColumnSchema::from_raw_type("raw", "varbinary(128)");
        assert_eq!(
            map_column_type(EngineType::Mysql, EngineType::Rustsql, &m_blob, false, None).sql_type,
            "BLOB"
        );

        // RustSQL -> Doris / MySQL / Postgres
        let r_int = ColumnSchema::from_raw_type("id", "INTEGER");
        assert_eq!(
            map_column_type(EngineType::Rustsql, EngineType::Doris, &r_int, true, None).sql_type,
            "BIGINT"
        );
        let r_real = ColumnSchema::from_raw_type("score", "REAL");
        assert_eq!(
            map_column_type(EngineType::Rustsql, EngineType::Mysql, &r_real, false, None).sql_type,
            "DOUBLE"
        );
        let r_json = ColumnSchema::from_raw_type("doc", "JSON");
        assert_eq!(
            map_column_type(EngineType::Rustsql, EngineType::Postgres, &r_json, false, None)
                .sql_type,
            "JSONB"
        );
        let r_blob = ColumnSchema::from_raw_type("bin", "BLOB");
        assert_eq!(
            map_column_type(EngineType::Rustsql, EngineType::Postgres, &r_blob, false, None)
                .sql_type,
            "BYTEA"
        );
        let r_untyped = ColumnSchema::from_raw_type("dyn_col", "");
        assert_eq!(
            to_canonical(EngineType::Rustsql, &r_untyped),
            CanonicalLogicalType::String
        );
    }

    #[test]
    fn cross_dialect_char_promotion_sqlserver_fsp7_rustsql_empty_raw_and_precheck_char_semantics() {
        // 1. RustSQL with non-empty data_type and empty raw_column_type must NOT collapse to String
        let mut rs_int = ColumnSchema::from_raw_type("id", "");
        rs_int.data_type = "integer".into();
        assert_eq!(
            to_canonical(EngineType::Rustsql, &rs_int),
            CanonicalLogicalType::Int64
        );
        // SQLite multi-word varying character & native character
        let rs_vc = ColumnSchema::from_raw_type("name", "VARYING CHARACTER(64)");
        assert_eq!(
            to_canonical(EngineType::Rustsql, &rs_vc),
            CanonicalLogicalType::Varchar { max_chars: 64 }
        );
        let rs_nc = ColumnSchema::from_raw_type("code", "NATIVE CHARACTER(16)");
        assert_eq!(
            to_canonical(EngineType::Rustsql, &rs_nc),
            CanonicalLogicalType::Char { max_chars: 16 }
        );

        // 2. SQL Server 7-digit fractional seconds preserved (0..=7)
        let ms_dt2 = ColumnSchema::from_raw_type("ts", "datetime2(7)");
        assert_eq!(
            to_canonical(EngineType::Sqlserver, &ms_dt2),
            CanonicalLogicalType::Timestamp {
                precision: 7,
                with_tz: false
            }
        );
        assert_eq!(
            map_column_type(EngineType::Sqlserver, EngineType::Sqlserver, &ms_dt2, false, None)
                .sql_type,
            "DATETIME2(7)"
        );
        let ms_time = ColumnSchema::from_raw_type("tm", "time");
        assert_eq!(
            to_canonical(EngineType::Sqlserver, &ms_time),
            CanonicalLogicalType::Time { precision: 7 }
        );

        // 3. Oversized Char promoted cleanly in MySQL (>255) and Doris (>65533 bytes)
        let pg_char500 = ColumnSchema::from_raw_type("bio", "char(500)");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_char500, false, None)
                .sql_type,
            "VARCHAR(500)"
        );
        let pg_char20k = ColumnSchema::from_raw_type("huge", "char(20000)");
        assert_eq!(
            map_column_type(EngineType::Postgres, EngineType::Mysql, &pg_char20k, false, None)
                .sql_type,
            "MEDIUMTEXT"
        );
        let pg_char30k = ColumnSchema::from_raw_type("huge_d", "char(30000)");
        let doris_m =
            map_column_type(EngineType::Postgres, EngineType::Doris, &pg_char30k, false, None);
        assert_eq!(doris_m.sql_type, "STRING");
        assert!(!doris_m.doris_key_eligible);
    }
}
