use super::lexer::{
    read_quoted_literal_at, read_sql_ident_at, read_word_at, skip_ws, split_top_level_commas,
    strip_leading_sql_comments, strip_non_conditional_comments,
};
use super::preprocess::{normalize_leading_column_type, strip_unsupported_tokens_outside_quotes};
use super::sql_ast::{extract_column_from_def, unquote_ident};
use crate::types::{ColumnSchema, TableSchema};
use sqlparser::ast::{AlterTableOperation, ColumnOption, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

/// Scans from an opening `'('` at `open_pos` and returns the byte index of the matching `')'`,
/// respecting nested parentheses and single/double/backtick quotes.
fn find_matching_paren(s: &str, open_pos: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if open_pos >= bytes.len() || bytes[open_pos] != b'(' {
        return None;
    }
    let mut i = open_pos + 1;
    let mut depth = 1usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => {
                quote = Some(b);
                i += 1;
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Returns `true` if `trailing` (table options after `CREATE TABLE (...)`) contains an unquoted
/// top-level `AS` or `SELECT` keyword, indicating `CREATE TABLE (...) [AS] SELECT ...` whose
/// final column list cannot be determined purely from the parenthesized column definitions.
fn trailing_has_ctas_select(trailing: &str) -> bool {
    let bytes = trailing.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < len {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => {
                quote = Some(b);
                i += 1;
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let at_start = i == 0 || !is_ident(bytes[i - 1]);
                if at_start {
                    if let Some((w, end)) = read_word_at(trailing, i) {
                        if w.eq_ignore_ascii_case("SELECT") || w.eq_ignore_ascii_case("AS") {
                            return true;
                        }
                        i = end;
                        continue;
                    }
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    false
}

/// Unescapes a MySQL single- or double-quoted SQL literal.
fn unescape_sql_string_literal(raw: &str) -> String {
    let bytes = raw.as_bytes();
    if bytes.len() < 2 {
        return raw.to_string();
    }
    let q = bytes[0];
    if !matches!(q, b'\'' | b'"') || *bytes.last().unwrap() != q {
        return raw.to_string();
    }
    let inner = &raw[1..raw.len() - 1];
    let ib = inner.as_bytes();
    let mut out = String::with_capacity(inner.len());
    let mut i = 0usize;
    while i < ib.len() {
        if ib[i] == b'\\' && i + 1 < ib.len() {
            match ib[i + 1] {
                b'n' => {
                    out.push('\n');
                    i += 2;
                }
                b'r' => {
                    out.push('\r');
                    i += 2;
                }
                b't' => {
                    out.push('\t');
                    i += 2;
                }
                b'\\' => {
                    out.push('\\');
                    i += 2;
                }
                b'\'' => {
                    out.push('\'');
                    i += 2;
                }
                b'"' => {
                    out.push('"');
                    i += 2;
                }
                _ => {
                    // Advance by full UTF-8 character width so `\` followed by multibyte UTF-8 never splits a char.
                    let ch = inner[i + 1..].chars().next().unwrap();
                    out.push(ch);
                    i += 1 + ch.len_utf8();
                }
            }
            continue;
        }
        if ib[i] == q && i + 1 < ib.len() && ib[i + 1] == q {
            out.push(q as char);
            i += 2;
            continue;
        }
        let ch = inner[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Extracts top-level table `COMMENT [=] '...'` from trailing `CREATE TABLE` options.
fn extract_table_comment_option(trailing: &str) -> Option<String> {
    let bytes = trailing.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < len {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => {
                quote = Some(b);
                i += 1;
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let at_start = i == 0 || !is_ident(bytes[i - 1]);
                if at_start {
                    if let Some((w, end)) = read_word_at(trailing, i) {
                        if w.eq_ignore_ascii_case("PARTITION") {
                            break;
                        }
                        if w.eq_ignore_ascii_case("COMMENT") {
                            let mut p = skip_ws(trailing, end);
                            if p < len && bytes[p] == b'=' {
                                p = skip_ws(trailing, p + 1);
                            }
                            if let Some((lit, _)) = read_quoted_literal_at(trailing, p) {
                                return Some(unescape_sql_string_literal(lit));
                            }
                        }
                        i = end;
                        continue;
                    }
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Extracts ordered column names from a key column list such as `` (`a`, `b`(64) DESC) ``.
/// Returns `None` if the list contains a functional/expression key part like `((lower(email)))`.
fn extract_key_column_list(spec: &str, start_pos: usize) -> Option<Vec<String>> {
    let bytes = spec.as_bytes();
    let mut i = start_pos;
    let mut quote: Option<u8> = None;
    let mut open_pos = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => {
                quote = Some(b);
                i += 1;
            }
            b'(' => {
                open_pos = Some(i);
                break;
            }
            _ => i += 1,
        }
    }
    let open = open_pos?;
    let close = find_matching_paren(spec, open)?;
    let inner = &spec[open + 1..close];
    let mut cols = Vec::new();
    for part in split_top_level_commas(inner) {
        let t = part.trim();
        if t.is_empty() {
            continue;
        }
        if t.starts_with('(') {
            return None;
        }
        let (ident, after_ident) = read_sql_ident_at(t, 0)?;
        let mut p = skip_ws(t, after_ident);
        if p < t.len() && t.as_bytes()[p] == b'(' {
            let p_close = find_matching_paren(t, p)?;
            let prefix_inner = t[p + 1..p_close].trim();
            if prefix_inner.is_empty() || !prefix_inner.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            p = skip_ws(t, p_close + 1);
        }
        if p < t.len() {
            let (ord_kw, after_ord) = read_word_at(t, p)?;
            if !ord_kw.eq_ignore_ascii_case("ASC") && !ord_kw.eq_ignore_ascii_case("DESC") {
                return None;
            }
            p = skip_ws(t, after_ord);
        }
        if p != t.len() {
            return None;
        }
        cols.push(unquote_ident(ident));
    }
    (!cols.is_empty()).then_some(cols)
}

enum CreateTableItem {
    PrimaryKey(Vec<String>),
    UniqueKey(Option<Vec<String>>),
    IgnoredConstraint,
    Column,
}

fn classify_create_table_item(item: &str) -> CreateTableItem {
    let Some((w1, p1)) = read_word_at(item, 0) else {
        return CreateTableItem::Column;
    };
    let u1 = w1.to_ascii_uppercase();
    match u1.as_str() {
        "PRIMARY" => {
            if let Some((w2, p2)) = read_word_at(item, p1) {
                if w2.eq_ignore_ascii_case("KEY") {
                    if let Some(cols) = extract_key_column_list(item, p2) {
                        return CreateTableItem::PrimaryKey(cols);
                    }
                    return CreateTableItem::IgnoredConstraint;
                }
            }
            CreateTableItem::Column
        }
        "UNIQUE" => CreateTableItem::UniqueKey(extract_key_column_list(item, p1)),
        "CONSTRAINT" => {
            let mut pos = p1;
            if let Some((w2, p2)) = read_word_at(item, pos) {
                let u2 = w2.to_ascii_uppercase();
                if !matches!(u2.as_str(), "PRIMARY" | "UNIQUE" | "FOREIGN" | "CHECK") {
                    pos = p2;
                }
            } else if let Some((_, p_sym)) = read_sql_ident_at(item, pos) {
                pos = p_sym;
            }
            if let Some((kw, after_kw)) = read_word_at(item, pos) {
                match kw.to_ascii_uppercase().as_str() {
                    "PRIMARY" => {
                        if let Some((w_key, p_key)) = read_word_at(item, after_kw) {
                            if w_key.eq_ignore_ascii_case("KEY") {
                                if let Some(cols) = extract_key_column_list(item, p_key) {
                                    return CreateTableItem::PrimaryKey(cols);
                                }
                            }
                        }
                        return CreateTableItem::IgnoredConstraint;
                    }
                    "UNIQUE" => {
                        return CreateTableItem::UniqueKey(extract_key_column_list(item, after_kw));
                    }
                    "FOREIGN" | "CHECK" => return CreateTableItem::IgnoredConstraint,
                    _ => {}
                }
            }
            CreateTableItem::IgnoredConstraint
        }
        "KEY" | "INDEX" | "FULLTEXT" | "SPATIAL" | "FOREIGN" | "CHECK" => {
            CreateTableItem::IgnoredConstraint
        }
        _ => CreateTableItem::Column,
    }
}

/// Strips MySQL-specific column-level trailing attributes (`VISIBLE`/`INVISIBLE`, `SRID <n>`,
/// `STORAGE DISK|MEMORY`, `COLUMN_FORMAT FIXED|DYNAMIC|DEFAULT`, `ENGINE_ATTRIBUTE='...'`,
/// `SECONDARY_ENGINE_ATTRIBUTE='...'`) that `sqlparser 0.52` does not accept inside column defs,
/// strictly outside quotes and after the column name identifier.
fn strip_extra_mysql_column_modifiers(tail: &str) -> String {
    let bytes = tail.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut paren_depth: usize = 0;
    let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            let ch = tail[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && q != b'`' && i < len {
                let next_ch = tail[i..].chars().next().unwrap();
                out.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == q {
                if i < len && bytes[i] == q {
                    out.push(q as char);
                    i += 1;
                } else {
                    quote = None;
                }
            }
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            out.push(b as char);
            i += 1;
            continue;
        }
        if b == b'(' {
            paren_depth += 1;
            out.push('(');
            i += 1;
            continue;
        }
        if b == b')' {
            paren_depth = paren_depth.saturating_sub(1);
            out.push(')');
            i += 1;
            continue;
        }
        let at_word_start = i == 0 || !is_ident(bytes[i - 1]);
        if paren_depth == 0 && at_word_start && (b.is_ascii_alphabetic() || b == b'_') {
            if let Some((word, w_end)) = read_word_at(tail, i) {
                let up = word.to_ascii_uppercase();
                match up.as_str() {
                    "VISIBLE" | "INVISIBLE" => {
                        i = w_end;
                        if !out.ends_with(' ') {
                            out.push(' ');
                        }
                        continue;
                    }
                    "SRID" | "STORAGE" | "COLUMN_FORMAT" => {
                        let p = skip_ws(tail, w_end);
                        if let Some((_, val_end)) = read_sql_ident_at(tail, p) {
                            i = val_end;
                            if !out.ends_with(' ') {
                                out.push(' ');
                            }
                            continue;
                        }
                    }
                    "ENGINE_ATTRIBUTE" | "SECONDARY_ENGINE_ATTRIBUTE" => {
                        let mut p = skip_ws(tail, w_end);
                        if p < len && bytes[p] == b'=' {
                            p = skip_ws(tail, p + 1);
                        }
                        if let Some((_, val_end)) = read_quoted_literal_at(tail, p) {
                            i = val_end;
                            if !out.ends_with(' ') {
                                out.push(' ');
                            }
                            continue;
                        }
                    }
                    _ => {}
                }
            }
        }
        let ch = tail[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn parse_single_mysql_column_def(item: &str) -> Option<(ColumnSchema, bool)> {
    let (_, after_name) = read_sql_ident_at(item, 0)?;
    let col_name_part = &item[..after_name];
    let raw_tail = &item[after_name..];
    let (norm_type, rest_tail) = normalize_leading_column_type(raw_tail);
    let stripped_rest = strip_unsupported_tokens_outside_quotes(rest_tail, true);
    let cleaned_rest = strip_extra_mysql_column_modifiers(&stripped_rest);
    let synth_sql = format!(
        "ALTER TABLE `__rustcdc_ct__` ADD COLUMN {}{}{}",
        col_name_part, norm_type, cleaned_rest
    );
    let dialect = MySqlDialect {};
    let stmts = Parser::parse_sql(&dialect, &synth_sql).ok()?;
    let Statement::AlterTable { mut operations, .. } = stmts.into_iter().next()? else {
        return None;
    };
    if operations.len() != 1 {
        return None;
    }
    let AlterTableOperation::AddColumn { column_def, .. } = operations.remove(0) else {
        return None;
    };
    let is_inline_unique = column_def.options.iter().any(|o| {
        matches!(
            o.option,
            ColumnOption::Unique {
                is_primary: false,
                ..
            }
        )
    });
    let (col, _) = extract_column_from_def(&column_def);
    Some((col, is_inline_unique))
}

/// Parses a MySQL `CREATE [IF NOT EXISTS] TABLE` binlog DDL into its exact point-in-time
/// `TableSchema` (column order, types, nullability, defaults, PK ordinal, unique keys, generated
/// flags, and table comment).
///
/// Returns `None` whenever the full column layout cannot be statically determined from the DDL
/// itself (such as `CREATE TEMPORARY TABLE`, `CREATE TABLE ... LIKE ...`, `CREATE TABLE ... AS
/// SELECT ...`, or any unparseable column definition) so callers can fall back to live source
/// introspection instead of producing a partial schema.
pub fn parse_mysql_create_table_schema(sql: &str, default_source_db: &str) -> Option<TableSchema> {
    let leading_stripped = strip_leading_sql_comments(sql);
    let comment_stripped = strip_non_conditional_comments(leading_stripped);
    let trimmed = comment_stripped.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }

    let (w1, p1) = read_word_at(trimmed, 0)?;
    if !w1.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    let after_create = skip_ws(trimmed, p1);
    if trimmed[after_create..].starts_with("/*!") {
        let close = trimmed[after_create + 3..].find("*/")?;
        let cond = &trimmed[after_create + 3..after_create + 3 + close];
        if cond.to_ascii_uppercase().contains("TEMPORARY") {
            return None;
        }
    }
    let (w2, mut pos) = read_word_at(trimmed, p1)?;
    if w2.eq_ignore_ascii_case("TEMPORARY") || !w2.eq_ignore_ascii_case("TABLE") {
        return None;
    }

    if let Some((wi, pi)) = read_word_at(trimmed, pos) {
        if wi.eq_ignore_ascii_case("IF") {
            let (wn, pn) = read_word_at(trimmed, pi)?;
            let (we, pe) = read_word_at(trimmed, pn)?;
            if !wn.eq_ignore_ascii_case("NOT") || !we.eq_ignore_ascii_case("EXISTS") {
                return None;
            }
            pos = pe;
        }
    }

    let (id1, p_id1) = read_sql_ident_at(trimmed, pos)?;
    let dot_pos = skip_ws(trimmed, p_id1);
    let (source_db, source_table, after_name) =
        if dot_pos < trimmed.len() && trimmed.as_bytes()[dot_pos] == b'.' {
            let (id2, p_id2) = read_sql_ident_at(trimmed, dot_pos + 1)?;
            (unquote_ident(id1), unquote_ident(id2), p_id2)
        } else {
            (default_source_db.to_string(), unquote_ident(id1), p_id1)
        };

    let open_pos = skip_ws(trimmed, after_name);
    if open_pos >= trimmed.len() || trimmed.as_bytes()[open_pos] != b'(' {
        return None;
    }
    let close_pos = find_matching_paren(trimmed, open_pos)?;
    let body = &trimmed[open_pos + 1..close_pos];
    let trailing = trimmed[close_pos + 1..].trim();
    if trailing_has_ctas_select(trailing) {
        return None;
    }

    let mut columns: Vec<ColumnSchema> = Vec::new();
    let mut table_pks: Vec<String> = Vec::new();
    let mut raw_unique_keys: Vec<Vec<String>> = Vec::new();

    for raw_item in split_top_level_commas(body) {
        let item = raw_item.trim();
        if item.is_empty() {
            continue;
        }
        match classify_create_table_item(item) {
            CreateTableItem::PrimaryKey(pks) => {
                table_pks = pks;
            }
            CreateTableItem::UniqueKey(Some(uk)) => {
                raw_unique_keys.push(uk);
            }
            CreateTableItem::UniqueKey(None) | CreateTableItem::IgnoredConstraint => {}
            CreateTableItem::Column => {
                let (col, is_inline_unique) = parse_single_mysql_column_def(item)?;
                if is_inline_unique {
                    raw_unique_keys.push(vec![col.name.clone()]);
                }
                columns.push(col);
            }
        }
    }

    if columns.is_empty() {
        return None;
    }

    let primary_keys: Vec<String> = if !table_pks.is_empty() {
        let mut resolved = Vec::with_capacity(table_pks.len());
        for pk_name in &table_pks {
            let col = columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(pk_name))?;
            col.is_primary_key = true;
            col.nullable = false;
            resolved.push(col.name.clone());
        }
        for (idx, pk_name) in resolved.iter().enumerate() {
            if let Some(col) = columns
                .iter_mut()
                .find(|c| c.name.eq_ignore_ascii_case(pk_name))
            {
                col.pk_ordinal = Some(idx as u32 + 1);
            }
        }
        resolved
    } else {
        let mut resolved = Vec::new();
        for col in &mut columns {
            if col.is_primary_key {
                col.nullable = false;
                col.pk_ordinal = Some(resolved.len() as u32 + 1);
                resolved.push(col.name.clone());
            }
        }
        resolved
    };

    let mut unique_keys: Vec<Vec<String>> = Vec::new();
    for uk in raw_unique_keys {
        let mut resolved_uk = Vec::with_capacity(uk.len());
        let mut valid = true;
        for col_name in &uk {
            match columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(col_name))
            {
                Some(col) if !col.is_virtual_generated => resolved_uk.push(col.name.clone()),
                _ => {
                    valid = false;
                    break;
                }
            }
        }
        if valid && !resolved_uk.is_empty() {
            unique_keys.push(resolved_uk);
        }
    }

    let comment = extract_table_comment_option(trailing);

    Some(TableSchema {
        database: source_db,
        table: source_table,
        columns,
        primary_keys,
        unique_keys,
        comment,
        table_model: Some("MYSQL".to_string()),
    })
}
