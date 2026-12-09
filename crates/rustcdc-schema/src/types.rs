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

    // Extract base type name before '(', '<' (Doris ARRAY<T>/MAP<K,V>/STRUCT<...>), or whitespace
    let base_end = lower
        .find(|c: char| c == '(' || c == '<' || c.is_ascii_whitespace())
        .unwrap_or(lower.len());
    let base_type = lower[..base_end].to_string();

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
    let is_unsigned = outside_parens
        .split_whitespace()
        .any(|tok| tok == "unsigned");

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
        let char_max_len = if matches!(parsed.base_type.as_str(), "char" | "varchar" | "binary" | "varbinary" | "bit") {
            parsed.args.first().copied()
        } else {
            None
        };
        let (numeric_precision, numeric_scale) = if matches!(
            parsed.base_type.as_str(),
            "decimal" | "decimalv3" | "numeric" | "float" | "double"
        ) {
            (
                parsed.args.first().map(|v| *v as u32),
                parsed.args.get(1).map(|v| *v as u32),
            )
        } else {
            (None, None)
        };
        let datetime_precision = if matches!(
            parsed.base_type.as_str(),
            "datetime" | "datetimev2" | "timestamp" | "time"
        ) {
            parsed.args.first().map(|v| *v as u8)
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
}
