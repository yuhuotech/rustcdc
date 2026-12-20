use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColumnSchema {
    pub name: String,
    pub raw_column_type: String,
    pub data_type: String,
    #[serde(default)]
    pub char_max_len: Option<u64>,
    #[serde(default)]
    pub numeric_precision: Option<u32>,
    #[serde(default)]
    pub numeric_scale: Option<u32>,
    #[serde(default)]
    pub datetime_precision: Option<u8>,
    #[serde(default)]
    pub is_unsigned: bool,
    #[serde(default = "default_true")]
    pub nullable: bool,
    #[serde(default)]
    pub default_value: Option<String>,
    #[serde(default)]
    pub default_is_expr: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub is_primary_key: bool,
    #[serde(default)]
    pub is_doris_key: bool,
    #[serde(default)]
    pub pk_ordinal: Option<u32>,
    #[serde(default)]
    pub auto_increment: bool,
    #[serde(default)]
    pub is_identity: bool,
    /// True for PostgreSQL/Kingbase `GENERATED ALWAYS AS IDENTITY` (requires `OVERRIDING SYSTEM VALUE`).
    #[serde(default)]
    pub identity_always: bool,
    #[serde(default)]
    pub is_generated: bool,
    #[serde(default)]
    pub is_virtual_generated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableIndexMeta {
    pub name: String,
    pub columns: Vec<String>,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub primary: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableSchema {
    pub database: String,
    pub table: String,
    pub columns: Vec<ColumnSchema>,
    pub primary_keys: Vec<String>,
    #[serde(default)]
    pub unique_keys: Vec<Vec<String>>,
    #[serde(default)]
    pub comment: Option<String>,
    /// For Doris tables: "UNIQUE" (MoW), "UNIQUE_MOR", "DUPLICATE", "AGGREGATE"
    #[serde(default)]
    pub table_model: Option<String>,
}

impl TableSchema {
    pub fn has_primary_key(&self) -> bool {
        !self.primary_keys.is_empty()
    }

    pub fn is_doris_unique(&self) -> bool {
        matches!(
            self.table_model.as_deref(),
            Some("UNIQUE" | "UNIQUE_MOW" | "UNIQUE_MOR")
        )
    }

    pub fn is_doris_unique_mow(&self) -> bool {
        matches!(self.table_model.as_deref(), Some("UNIQUE" | "UNIQUE_MOW"))
    }

    pub fn column(&self, name: &str) -> Option<&ColumnSchema> {
        self.columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSqlType {
    pub base_type: String,
    pub args: Vec<u64>,
    pub is_unsigned: bool,
}

/// Parses a MySQL or Doris `COLUMN_TYPE` string such as:
/// - `tinyint(3) unsigned zerofill`
/// - `varchar(255)`
/// - `decimalv3(18, 2)`
/// - `datetime(6)`
/// - `enum('a','b')`
pub fn parse_sql_type(raw: &str) -> ParsedSqlType {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();

    // Check `unsigned` ONLY outside parentheses and angle brackets so `enum('signed','unsigned')`
    // and `struct<a:int unsigned>` are never misclassified as top-level unsigned.
    let outside_parens: String = if let (Some(open), Some(close)) = (lower.find('<'), lower.rfind('>')) {
        if open < close {
            format!("{} {}", &lower[..open], &lower[close + 1..])
        } else {
            lower.clone()
        }
    } else if let (Some(open), Some(close)) = (lower.find('('), lower.rfind(')')) {
        if open < close {
            format!("{} {}", &lower[..open], &lower[close + 1..])
        } else {
            lower.clone()
        }
    } else {
        lower.clone()
    };
    let outside_words: Vec<&str> = outside_parens.split_whitespace().collect();
    let is_unsigned = outside_words.contains(&"unsigned");

    // Recognize multi-word SQL base types before splitting at the first whitespace
    // (also handles forms like `timestamp(6) with time zone`).
    let base_type = match outside_words.as_slice() {
        ["character", "varying", ..] => "character varying".to_string(),
        ["char", "varying", ..] => "char varying".to_string(),
        ["varying", "character", ..] => "varying character".to_string(),
        ["native", "character", ..] => "native character".to_string(),
        ["double", "precision", ..] => "double precision".to_string(),
        ["time", "with", "time", "zone", ..] => "time with time zone".to_string(),
        ["time", "without", "time", "zone", ..] => "time without time zone".to_string(),
        ["timestamp", "with", "time", "zone", ..] => "timestamp with time zone".to_string(),
        ["timestamp", "without", "time", "zone", ..] => "timestamp without time zone".to_string(),
        _ => {
            // Extract base type name before '(', '<' (Doris ARRAY<T>/MAP<K,V>/STRUCT<...>), or whitespace
            let base_end = lower
                .find(|c: char| c == '(' || c == '<' || c.is_ascii_whitespace())
                .unwrap_or(lower.len());
            lower[..base_end].to_string()
        }
    };

    let mut args = Vec::new();
    if !matches!(base_type.as_str(), "enum" | "set" | "array" | "map" | "struct") {
        if let Some(open) = lower.find('(') {
            if let Some(close_rel) = lower[open + 1..].find(')') {
                let inner = &lower[open + 1..open + 1 + close_rel];
                for part in inner.split(',') {
                    if let Ok(num) = part.trim().parse::<u64>() {
                        args.push(num);
                    }
                }
            }
        }
    }

    ParsedSqlType {
        base_type,
        args,
        is_unsigned,
    }
}

impl ColumnSchema {
    pub fn from_raw_type(name: impl Into<String>, raw_type: impl Into<String>) -> Self {
        let raw = raw_type.into();
        let parsed = parse_sql_type(&raw);
        let char_max_len = if matches!(
            parsed.base_type.as_str(),
            "char"
                | "character"
                | "varchar"
                | "character varying"
                | "char varying"
                | "binary"
                | "varbinary"
                | "bit"
        ) {
            parsed.args.first().copied()
        } else {
            None
        };
        let (numeric_precision, numeric_scale) = if matches!(
            parsed.base_type.as_str(),
            "decimal" | "decimalv3" | "numeric" | "float" | "double" | "double precision"
        ) {
            (
                parsed
                    .args
                    .first()
                    .map(|v| u32::try_from(*v).unwrap_or(u32::MAX)),
                parsed
                    .args
                    .get(1)
                    .map(|v| u32::try_from(*v).unwrap_or(u32::MAX)),
            )
        } else {
            (None, None)
        };
        let datetime_precision = if matches!(
            parsed.base_type.as_str(),
            "datetime"
                | "datetimev2"
                | "timestamp"
                | "timestamp with time zone"
                | "timestamp without time zone"
                | "time"
                | "time with time zone"
                | "time without time zone"
        ) {
            parsed
                .args
                .first()
                .map(|v| u8::try_from(*v).unwrap_or(u8::MAX))
        } else {
            None
        };

        Self {
            name: name.into(),
            raw_column_type: raw,
            data_type: parsed.base_type,
            char_max_len,
            numeric_precision,
            numeric_scale,
            datetime_precision,
            is_unsigned: parsed.is_unsigned,
            nullable: true,
            default_value: None,
            default_is_expr: false,
            comment: None,
            is_primary_key: false,
            is_doris_key: false,
            pk_ordinal: None,
            auto_increment: false,
            is_identity: false,
            identity_always: false,
            is_generated: false,
            is_virtual_generated: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_complex_mysql_and_doris_types() {
        let t1 = parse_sql_type("tinyint(3) unsigned zerofill");
        assert_eq!(t1.base_type, "tinyint");
        assert_eq!(t1.args, vec![3]);
        assert!(t1.is_unsigned);

        let t2 = parse_sql_type("decimalv3(18, 2)");
        assert_eq!(t2.base_type, "decimalv3");
        assert_eq!(t2.args, vec![18, 2]);
        assert!(!t2.is_unsigned);

        let t3 = parse_sql_type("enum('signed','unsigned')");
        assert_eq!(t3.base_type, "enum");
        assert!(t3.args.is_empty());
        assert!(!t3.is_unsigned);

        let t4 = parse_sql_type("array<varchar(64)>");
        assert_eq!(t4.base_type, "array");
        assert!(t4.args.is_empty());

        let t5 = parse_sql_type("map<string, decimalv3(10,2)>");
        assert_eq!(t5.base_type, "map");

        let t6 = parse_sql_type("struct<a:int,b:string>");
        assert_eq!(t6.base_type, "struct");

        let c = ColumnSchema::from_raw_type("created_at", "datetime(6)");
        assert_eq!(c.datetime_precision, Some(6));
    }

    #[test]
    fn parses_multiword_sql_types_char_max_len_and_saturating_casts() {
        let cv = ColumnSchema::from_raw_type("v1", "CHARACTER VARYING(128)");
        assert_eq!(cv.data_type, "character varying");
        assert_eq!(cv.char_max_len, Some(128));

        let chv = ColumnSchema::from_raw_type("v2", "char varying(64)");
        assert_eq!(chv.data_type, "char varying");
        assert_eq!(chv.char_max_len, Some(64));

        let ch = ColumnSchema::from_raw_type("c1", "character(16)");
        assert_eq!(ch.data_type, "character");
        assert_eq!(ch.char_max_len, Some(16));

        let dp = parse_sql_type("DOUBLE PRECISION UNSIGNED");
        assert_eq!(dp.base_type, "double precision");
        assert!(dp.is_unsigned);

        let tz = ColumnSchema::from_raw_type("t1", "time(4) with time zone");
        assert_eq!(tz.data_type, "time with time zone");
        assert_eq!(tz.datetime_precision, Some(4));

        let t_notz = ColumnSchema::from_raw_type("t2", "time without time zone");
        assert_eq!(t_notz.data_type, "time without time zone");
        assert_eq!(t_notz.datetime_precision, None);

        let tstz = ColumnSchema::from_raw_type("ts1", "timestamp(6) with time zone");
        assert_eq!(tstz.data_type, "timestamp with time zone");
        assert_eq!(tstz.datetime_precision, Some(6));

        let ts_notz = ColumnSchema::from_raw_type("ts2", "timestamp(3) without time zone");
        assert_eq!(ts_notz.data_type, "timestamp without time zone");
        assert_eq!(ts_notz.datetime_precision, Some(3));

        // Saturating conversions must never silently wrap around u32::MAX / u8::MAX
        let huge_dec = ColumnSchema::from_raw_type("d", "decimal(5000000000, 4294967300)");
        assert_eq!(huge_dec.numeric_precision, Some(u32::MAX));
        assert_eq!(huge_dec.numeric_scale, Some(u32::MAX));

        let huge_ts = ColumnSchema::from_raw_type("ts", "datetime(300)");
        assert_eq!(huge_ts.datetime_precision, Some(u8::MAX));
    }
}
