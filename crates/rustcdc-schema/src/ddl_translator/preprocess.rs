use super::lexer::{
    is_single_sql_ident, read_quoted_literal_at, read_sql_ident_at, read_uint_at, read_word_at,
    skip_ws, split_top_level_commas, strip_leading_sql_comments, strip_non_conditional_comments,
};
use super::sql_ast::unquote_ident;

/// Parses `ALTER [IGNORE] TABLE <target> <body...>` into `(source_db, source_table, header_sql, body)`.
fn parse_alter_table_header<'a>(
    sql: &'a str,
    default_db: &str,
) -> Option<(String, String, String, &'a str)> {
    let (w1, p1) = read_word_at(sql, 0)?;
    if !w1.eq_ignore_ascii_case("ALTER") {
        return None;
    }
    let (w2, mut p2) = read_word_at(sql, p1)?;
    if w2.eq_ignore_ascii_case("IGNORE") {
        let (w3, p3) = read_word_at(sql, p2)?;
        if !w3.eq_ignore_ascii_case("TABLE") {
            return None;
        }
        p2 = p3;
    } else if !w2.eq_ignore_ascii_case("TABLE") {
        return None;
    }
    let (id1, p_id1) = read_sql_ident_at(sql, p2)?;
    let dot_pos = skip_ws(sql, p_id1);
    let (sdb, stbl, header_sql, body_pos) =
        if dot_pos < sql.len() && sql.as_bytes()[dot_pos] == b'.' {
            let (id2, p_id2) = read_sql_ident_at(sql, dot_pos + 1)?;
            (
                unquote_ident(id1),
                unquote_ident(id2),
                format!("ALTER TABLE {}.{}", id1, id2),
                p_id2,
            )
        } else {
            (
                default_db.to_string(),
                unquote_ident(id1),
                format!("ALTER TABLE {}", id1),
                p_id1,
            )
        };
    Some((sdb, stbl, header_sql, sql[body_pos..].trim()))
}

fn is_partition_drop_or_truncate_clause(clause: &str) -> bool {
    let Some((w1, p1)) = read_word_at(clause, 0) else {
        return false;
    };
    if !w1.eq_ignore_ascii_case("DROP") && !w1.eq_ignore_ascii_case("TRUNCATE") {
        return false;
    }
    let Some((w2, _)) = read_word_at(clause, p1) else {
        return false;
    };
    w2.eq_ignore_ascii_case("PARTITION")
}

fn read_ident_or_quoted_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    read_sql_ident_at(s, pos).or_else(|| read_quoted_literal_at(s, pos))
}

fn skip_opt_eq(s: &str, p: usize) -> usize {
    let i = skip_ws(s, p);
    if i < s.len() && s.as_bytes()[i] == b'=' {
        skip_ws(s, i + 1)
    } else {
        i
    }
}

/// Returns `true` ONLY when the entire `clause` consists exclusively of recognized MySQL
/// table-level options (`COMMENT=...`, `ENGINE=...`, `AUTO_INCREMENT=...`, `DEFAULT CHARSET=...`,
/// `CONVERT TO CHARACTER SET ...`, `ROW_FORMAT=...`, `ALGORITHM=...`, `LOCK=...`, etc.).
pub(super) fn is_pure_table_options_clause(clause: &str) -> bool {
    let mut pos = skip_ws(clause, 0);
    if pos >= clause.len() {
        return false;
    }
    let mut consumed_any = false;

    while pos < clause.len() {
        let Some((w1, p1)) = read_word_at(clause, pos) else {
            return false;
        };
        let u1 = w1.to_ascii_uppercase();
        let next_pos = match u1.as_str() {
            "FORCE" => p1,
            "COMMENT" => {
                let vpos = skip_opt_eq(clause, p1);
                let Some((_, end)) = read_quoted_literal_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "ENGINE" | "ROW_FORMAT" | "ALGORITHM" | "LOCK" | "INSERT_METHOD" | "TABLESPACE" => {
                let vpos = skip_opt_eq(clause, p1);
                let Some((_, end)) = read_sql_ident_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "AUTO_INCREMENT"
            | "KEY_BLOCK_SIZE"
            | "DELAY_KEY_WRITE"
            | "CHECKSUM"
            | "AVG_ROW_LENGTH"
            | "MAX_ROWS"
            | "MIN_ROWS" => {
                let vpos = skip_opt_eq(clause, p1);
                let Some((_, end)) = read_uint_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "STATS_PERSISTENT" | "STATS_AUTO_RECALC" | "STATS_SAMPLE_PAGES" | "PACK_KEYS" => {
                let vpos = skip_opt_eq(clause, p1);
                if let Some((_, end)) = read_uint_at(clause, vpos) {
                    end
                } else if let Some((_, end)) = read_sql_ident_at(clause, vpos) {
                    end
                } else {
                    return false;
                }
            }
            "COMPRESSION" | "ENCRYPTION" => {
                let vpos = skip_opt_eq(clause, p1);
                if let Some((_, end)) = read_quoted_literal_at(clause, vpos) {
                    end
                } else if let Some((_, end)) = read_sql_ident_at(clause, vpos) {
                    end
                } else {
                    return false;
                }
            }
            "DATA" | "INDEX" => {
                let Some((w2, p2)) = read_word_at(clause, p1) else {
                    return false;
                };
                if !w2.eq_ignore_ascii_case("DIRECTORY") {
                    return false;
                }
                let vpos = skip_opt_eq(clause, p2);
                let Some((_, end)) = read_quoted_literal_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "DEFAULT" => {
                let Some((w2, p2)) = read_word_at(clause, p1) else {
                    return false;
                };
                let u2 = w2.to_ascii_uppercase();
                match u2.as_str() {
                    "CHARSET" | "COLLATE" => {
                        let vpos = skip_opt_eq(clause, p2);
                        let Some((_, end)) = read_ident_or_quoted_at(clause, vpos) else {
                            return false;
                        };
                        end
                    }
                    "CHARACTER" => {
                        let Some((w3, p3)) = read_word_at(clause, p2) else {
                            return false;
                        };
                        if !w3.eq_ignore_ascii_case("SET") {
                            return false;
                        }
                        let vpos = skip_opt_eq(clause, p3);
                        let Some((_, end)) = read_ident_or_quoted_at(clause, vpos) else {
                            return false;
                        };
                        end
                    }
                    _ => return false,
                }
            }
            "CHARSET" | "COLLATE" => {
                let vpos = skip_opt_eq(clause, p1);
                let Some((_, end)) = read_ident_or_quoted_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "CHARACTER" => {
                let Some((w2, p2)) = read_word_at(clause, p1) else {
                    return false;
                };
                if !w2.eq_ignore_ascii_case("SET") {
                    return false;
                }
                let vpos = skip_opt_eq(clause, p2);
                let Some((_, end)) = read_ident_or_quoted_at(clause, vpos) else {
                    return false;
                };
                end
            }
            "CONVERT" => {
                let Some((w2, p2)) = read_word_at(clause, p1) else {
                    return false;
                };
                let Some((w3, p3)) = read_word_at(clause, p2) else {
                    return false;
                };
                let Some((w4, p4)) = read_word_at(clause, p3) else {
                    return false;
                };
                if !w2.eq_ignore_ascii_case("TO")
                    || !w3.eq_ignore_ascii_case("CHARACTER")
                    || !w4.eq_ignore_ascii_case("SET")
                {
                    return false;
                }
                let Some((_, mut end)) = read_ident_or_quoted_at(clause, p4) else {
                    return false;
                };
                if let Some((w_col, p_col)) = read_word_at(clause, end) {
                    if w_col.eq_ignore_ascii_case("COLLATE") {
                        let Some((_, cend)) = read_ident_or_quoted_at(clause, p_col) else {
                            return false;
                        };
                        end = cend;
                    }
                }
                end
            }
            _ => return false,
        };
        consumed_any = true;
        pos = skip_ws(clause, next_pos);
    }
    consumed_any
}

/// Returns `true` for benign non-column `ALTER TABLE` sub-clauses unsupported by `sqlparser 0.52.0`
/// (secondary/unique/fulltext/spatial indexes, foreign keys, pure table options).
pub(super) fn is_benign_noop_alter_clause(clause: &str) -> bool {
    if is_pure_table_options_clause(clause) {
        return true;
    }
    let Some((w1, p1)) = read_word_at(clause, 0) else {
        return false;
    };
    let u1 = w1.to_ascii_uppercase();
    let w2_pair = read_word_at(clause, p1);
    let u2 = w2_pair.map(|(w, _)| w.to_ascii_uppercase());
    let w3_pair = w2_pair.and_then(|(_, p2)| read_word_at(clause, p2));
    let u3 = w3_pair.map(|(w, _)| w.to_ascii_uppercase());

    match (u1.as_str(), u2.as_deref(), u3.as_deref()) {
        ("DROP", Some("INDEX" | "KEY"), _) => true,
        ("DROP", Some("FOREIGN"), Some("KEY")) => true,
        ("ADD", Some("INDEX" | "KEY" | "FULLTEXT" | "SPATIAL" | "UNIQUE"), _) => true,
        ("ADD", Some("FOREIGN"), Some("KEY")) => true,
        ("ADD", Some("CONSTRAINT"), _) => {
            // `ADD CONSTRAINT [symbol] (FOREIGN KEY | UNIQUE | CHECK | FULLTEXT | SPATIAL | INDEX | KEY)`
            if let Some((_, p2)) = w2_pair {
                let after_sym = if matches!(
                    u3.as_deref(),
                    Some("FOREIGN" | "UNIQUE" | "CHECK" | "FULLTEXT" | "SPATIAL" | "INDEX" | "KEY")
                ) {
                    p2
                } else if let Some((_, p_sym)) = read_sql_ident_at(clause, p2) {
                    p_sym
                } else {
                    p2
                };
                read_word_at(clause, after_sym).is_some_and(|(kw, _)| {
                    matches!(
                        kw.to_ascii_uppercase().as_str(),
                        "FOREIGN" | "UNIQUE" | "CHECK" | "FULLTEXT" | "SPATIAL" | "INDEX" | "KEY"
                    )
                })
            } else {
                false
            }
        }
        ("RENAME", Some("INDEX" | "KEY"), _) => true,
        ("ALTER", Some("INDEX"), _) => true,
        ("ENABLE" | "DISABLE", Some("KEYS"), None) => true,
        ("ORDER", Some("BY"), _) => true,
        _ => false,
    }
}

/// Expands parenthesized multi-column `ADD [COLUMN] (col1 ..., col2 ...)` into separate
/// `ADD COLUMN ...` clauses (ignoring any embedded benign index definitions).
fn try_expand_paren_add_columns(clause: &str) -> Option<Vec<String>> {
    let (w1, p1) = read_word_at(clause, 0)?;
    if !w1.eq_ignore_ascii_case("ADD") {
        return None;
    }
    let mut p = skip_ws(clause, p1);
    if let Some((w2, p2)) = read_word_at(clause, p) {
        if w2.eq_ignore_ascii_case("COLUMN") {
            p = skip_ws(clause, p2);
        }
    }
    if p >= clause.len() || clause.as_bytes()[p] != b'(' {
        return None;
    }
    // Find matching closing ')' respecting nested parens and quotes
    let bytes = clause.as_bytes();
    let mut i = p + 1;
    let mut depth = 1usize;
    let mut quote: Option<u8> = None;
    let mut close_idx = None;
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
                    close_idx = Some(i);
                    break;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    let close = close_idx?;
    let trailing = clause[close + 1..].trim();
    if !trailing.is_empty() && !is_pure_table_options_clause(trailing) {
        return None;
    }
    let inner = &clause[p + 1..close];
    let items = split_top_level_commas(inner);
    let mut expanded = Vec::new();
    for item in items {
        let t = item.trim();
        if t.is_empty() {
            continue;
        }
        // Skip embedded index/constraint specs inside `ADD (...)` if present
        if let Some((first_w, _)) = read_word_at(t, 0) {
            if matches!(
                first_w.to_ascii_uppercase().as_str(),
                "INDEX" | "KEY" | "UNIQUE" | "FULLTEXT" | "SPATIAL" | "FOREIGN" | "CONSTRAINT" | "CHECK"
            ) {
                continue;
            }
        }
        expanded.push(format!("ADD COLUMN {}", t));
    }
    Some(expanded)
}

/// Reads a balanced `(...)` group starting at `pos` (after skipping whitespace), respecting quotes.
fn read_paren_group_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    let start = skip_ws(s, pos);
    let bytes = s.as_bytes();
    if start >= bytes.len() || bytes[start] != b'(' {
        return None;
    }
    let mut i = start + 1;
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
                    return Some((&s[start..=i], i + 1));
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Normalizes the leading SQL column data type and its immediately-following numeric modifiers
/// (`UNSIGNED`, `SIGNED`, `ZEROFILL`) into `sqlparser-0.52`-compatible SQL, without ever touching
/// trailing column identifiers such as `AFTER zerofill` or `AFTER signed`.
pub(super) fn normalize_leading_column_type(tail: &str) -> (String, &str) {
    let Some((w1, mut pos)) = read_word_at(tail, 0) else {
        return (String::new(), tail);
    };
    let u1 = w1.to_ascii_uppercase();
    let mut base_upper = u1.clone();
    let mut type_raw_end = pos;

    // Recognize multi-word MySQL base types (`DOUBLE PRECISION`, `CHARACTER VARYING`, `CHAR VARYING`)
    if let Some((w2, p2)) = read_word_at(tail, pos) {
        let u2 = w2.to_ascii_uppercase();
        if (u1 == "DOUBLE" && u2 == "PRECISION")
            || ((u1 == "CHARACTER" || u1 == "CHAR") && u2 == "VARYING")
        {
            base_upper = format!("{} {}", u1, u2);
            pos = p2;
            type_raw_end = p2;
        }
    }

    let paren_opt = if let Some((paren, p_after_paren)) = read_paren_group_at(tail, pos) {
        pos = p_after_paren;
        type_raw_end = p_after_paren;
        Some(paren)
    } else {
        None
    };

    // Consume numeric modifiers (`UNSIGNED`, `SIGNED`, `ZEROFILL`) ONLY immediately after the type token.
    let mut saw_unsigned = false;
    let mut saw_signed_or_zerofill = false;
    while let Some((mod_w, p_mod)) = read_word_at(tail, pos) {
        let mu = mod_w.to_ascii_uppercase();
        match mu.as_str() {
            "UNSIGNED" => {
                saw_unsigned = true;
                pos = p_mod;
            }
            "SIGNED" | "ZEROFILL" => {
                saw_signed_or_zerofill = true;
                pos = p_mod;
            }
            _ => break,
        }
    }

    let rest = &tail[pos..];
    match base_upper.as_str() {
        // `sqlparser 0.52` rejects `FLOAT(M, D)` and `FLOAT UNSIGNED` / `SIGNED` / `ZEROFILL`.
        "FLOAT" => {
            let keep_paren = paren_opt.filter(|p| !p.contains(','));
            let normalized = match keep_paren {
                Some(p) => format!(" {}{}", w1, p),
                None => format!(" {}", w1),
            };
            (normalized, rest)
        }
        // `sqlparser 0.52` rejects `DOUBLE(M, D)`, `DOUBLE PRECISION(M, D)`, `DOUBLE UNSIGNED`, etc.
        "DOUBLE" | "DOUBLE PRECISION" | "REAL" => {
            let head = if base_upper == "DOUBLE PRECISION" {
                "DOUBLE PRECISION"
            } else {
                w1
            };
            (format!(" {}", head), rest)
        }
        // `sqlparser 0.52` rejects `DECIMAL(M, D) UNSIGNED`, `DECIMAL(M) UNSIGNED`, `NUMERIC(...) UNSIGNED`, etc.
        "DECIMAL" | "NUMERIC" | "DEC" | "FIXED" => {
            let head = if base_upper == "FIXED" { "DECIMAL" } else { w1 };
            let normalized = match paren_opt {
                Some(p) => format!(" {}{}", head, p),
                None => format!(" {}", head),
            };
            (normalized, rest)
        }
        // Integer types: keep `UNSIGNED` (supported by `sqlparser 0.52` and needed for widening), strip `SIGNED` / `ZEROFILL`.
        "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "INTEGER" | "BIGINT" => {
            if saw_signed_or_zerofill || saw_unsigned {
                let mut normalized = format!(" {}", w1);
                if let Some(p) = paren_opt {
                    normalized.push_str(p);
                }
                if saw_unsigned {
                    normalized.push_str(" UNSIGNED");
                }
                (normalized, rest)
            } else {
                (tail[..type_raw_end].to_string(), rest)
            }
        }
        _ => (tail[..type_raw_end].to_string(), &tail[type_raw_end..]),
    }
}

/// Rewrites MySQL bit literals `b'...'` and strips online DDL (`ALGORITHM=...`, `LOCK=...`)
/// and optional column-level `CHARACTER SET <id>`, `CHARSET <id>`, `COLLATE <id>`
/// strictly outside single/double quotes (preserving column names, `AFTER <col>`, and quoted string contents).
pub(super) fn strip_unsupported_tokens_outside_quotes(s: &str, strip_col_attrs: bool) -> String {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut prev_was_after = false;

    let is_ident_char = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            let ch = s[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            if b == b'\\' && q != b'`' && i < len {
                let next_ch = s[i..].chars().next().unwrap();
                out.push(next_ch);
                i += next_ch.len_utf8();
            } else if b == q {
                if i < len && bytes[i] == q {
                    out.push(q as char);
                    i += 1;
                } else {
                    quote = None;
                    prev_was_after = false;
                }
            }
            continue;
        }

        // MySQL bit literal `b'01...'` / `B'01...'` -> `__xsync_bit__('01...')`
        if (b == b'b' || b == b'B')
            && i + 2 < len
            && bytes[i + 1] == b'\''
            && (i == 0 || !is_ident_char(bytes[i - 1]))
        {
            let mut j = i + 2;
            while j < len && (bytes[j] == b'0' || bytes[j] == b'1') {
                j += 1;
            }
            if j > i + 2 && j < len && bytes[j] == b'\'' {
                out.push_str("__xsync_bit__('");
                out.push_str(&s[i + 2..j]);
                out.push_str("')");
                i = j + 1;
                prev_was_after = false;
                continue;
            }
        }

        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            out.push(b as char);
            i += 1;
            continue;
        }

        let at_word_start = i == 0 || !is_ident_char(bytes[i - 1]);
        if at_word_start && (b.is_ascii_alphabetic() || b == b'_') {
            if let Some((word, w_end)) = read_word_at(s, i) {
                let up = word.to_ascii_uppercase();
                // Protect the column identifier immediately following `AFTER` (e.g. `AFTER zerofill`, `AFTER collate`).
                if prev_was_after {
                    out.push_str(word);
                    i = w_end;
                    prev_was_after = false;
                    continue;
                }
                if up == "AFTER" {
                    out.push_str(word);
                    i = w_end;
                    prev_was_after = true;
                    continue;
                }
                // Online DDL clauses: ALGORITHM [=] DEFAULT|INSTANT|INPLACE|COPY, LOCK [=] DEFAULT|NONE|SHARED|EXCLUSIVE
                if up == "ALGORITHM" || up == "LOCK" {
                    let p = skip_opt_eq(s, w_end);
                    if let Some((val, v_end)) = read_word_at(s, p) {
                        let vu = val.to_ascii_uppercase();
                        let matched = (up == "ALGORITHM"
                            && matches!(vu.as_str(), "DEFAULT" | "INSTANT" | "INPLACE" | "COPY"))
                            || (up == "LOCK"
                                && matches!(vu.as_str(), "DEFAULT" | "NONE" | "SHARED" | "EXCLUSIVE"));
                        if matched {
                            i = v_end;
                            if !out.ends_with(' ') {
                                out.push(' ');
                            }
                            continue;
                        }
                    }
                }
                if strip_col_attrs {
                    if up == "COLLATE" || up == "CHARSET" {
                        let vpos = skip_opt_eq(s, w_end);
                        if let Some((_, val_end)) = read_ident_or_quoted_at(s, vpos) {
                            i = val_end;
                            if !out.ends_with(' ') {
                                out.push(' ');
                            }
                            continue;
                        }
                    }
                    if up == "CHARACTER" {
                        if let Some((w2, p2)) = read_word_at(s, w_end) {
                            if w2.eq_ignore_ascii_case("SET") {
                                let vpos = skip_opt_eq(s, p2);
                                if let Some((_, val_end)) = read_ident_or_quoted_at(s, vpos) {
                                    i = val_end;
                                    if !out.ends_with(' ') {
                                        out.push(' ');
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                }
                out.push_str(word);
                i = w_end;
                continue;
            }
        }

        let ch = s[i..].chars().next().unwrap();
        if !ch.is_ascii_whitespace() {
            prev_was_after = false;
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Cleans a kept `ALTER TABLE` sub-clause while protecting column names after `ADD`/`MODIFY`/`CHANGE`
/// from column-attribute stripping (`CHARACTER SET`, `CHARSET`, `COLLATE`, `ZEROFILL`, `SIGNED`).
fn clean_alter_subclause(clause: &str) -> String {
    let Some((w1, p1)) = read_word_at(clause, 0) else {
        return strip_unsupported_tokens_outside_quotes(clause, false);
    };
    let u1 = w1.to_ascii_uppercase();
    let skip_idents = match u1.as_str() {
        "ADD" | "MODIFY" => Some(1usize),
        "CHANGE" => Some(2usize),
        _ => None,
    };
    let Some(num_idents) = skip_idents else {
        return strip_unsupported_tokens_outside_quotes(clause, false);
    };
    let mut pos = p1;
    if let Some((w2, p2)) = read_word_at(clause, pos) {
        if w2.eq_ignore_ascii_case("COLUMN") {
            pos = p2;
        }
    }
    // Optional `IF NOT EXISTS` after `ADD [COLUMN]`
    if u1 == "ADD" {
        if let Some((wi, pi)) = read_word_at(clause, pos) {
            if wi.eq_ignore_ascii_case("IF") {
                if let Some((wn, pn)) = read_word_at(clause, pi) {
                    if wn.eq_ignore_ascii_case("NOT") {
                        if let Some((we, pe)) = read_word_at(clause, pn) {
                            if we.eq_ignore_ascii_case("EXISTS") {
                                pos = pe;
                            }
                        }
                    }
                }
            }
        }
    }
    for _ in 0..num_idents {
        let Some((_, next_p)) = read_sql_ident_at(clause, pos) else {
            return strip_unsupported_tokens_outside_quotes(clause, false);
        };
        pos = next_p;
    }
    let prefix = &clause[..pos];
    let (norm_type, after_type) = normalize_leading_column_type(&clause[pos..]);
    let tail = strip_unsupported_tokens_outside_quotes(after_type, true);
    format!("{}{}{}", prefix, norm_type, tail).trim().to_string()
}

pub(super) struct PreprocessedAlterPlan {
    /// Non-ALTER SQL or remaining `ALTER TABLE <target> <clauses>` ready for `sqlparser 0.52.0`.
    pub(super) sql: Option<String>,
    /// Extracted `ALTER TABLE <target> (DROP|TRUNCATE) PARTITION ...` statements.
    pub(super) partition_sqls: Vec<String>,
    /// Set when the statement was an `ALTER TABLE` whose every sub-clause was a verified benign no-op.
    pub(super) benign_noop_target: Option<(String, String)>,
}

/// Preprocesses MySQL DDL statements strictly outside quotes and comments (CORE-P0-10):
/// 1. Strips column-level `CHARACTER SET`, `CHARSET`, `COLLATE`, `ZEROFILL`, and online DDL options.
/// 2. Splits multi-action `ALTER TABLE`, strips benign no-op index/FK/table-option clauses, and
///    detects all-benign `ALTER TABLE` statements so they never halt sync as `UnparsedAlter`.
/// 3. Expands parenthesized multi-column `ADD [COLUMN] (col1 ..., col2 ...)`.
/// 4. Separates `DROP/TRUNCATE PARTITION` actions from column actions in multi-action `ALTER TABLE`.
pub(super) fn preprocess_mysql_alter_ddl_plan(sql: &str, default_db: &str) -> PreprocessedAlterPlan {
    let leading_stripped = strip_leading_sql_comments(sql);
    let comment_stripped = strip_non_conditional_comments(leading_stripped);
    let trimmed = comment_stripped.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return PreprocessedAlterPlan {
            sql: None,
            partition_sqls: Vec::new(),
            benign_noop_target: None,
        };
    }

    let Some((sdb, stbl, header_sql, body)) = parse_alter_table_header(trimmed, default_db) else {
        let cleaned = strip_unsupported_tokens_outside_quotes(trimmed, false)
            .trim()
            .trim_end_matches(',')
            .trim()
            .to_string();
        return PreprocessedAlterPlan {
            sql: if cleaned.is_empty() { None } else { Some(cleaned) },
            partition_sqls: Vec::new(),
            benign_noop_target: None,
        };
    };

    let raw_parts = split_top_level_commas(body);
    let mut merged_parts: Vec<String> = Vec::with_capacity(raw_parts.len());
    for part in raw_parts {
        let t = part.trim();
        if t.is_empty() {
            continue;
        }
        // Keep comma-separated partition names attached to their preceding DROP/TRUNCATE PARTITION clause
        // without absorbing standalone table options like `FORCE` (`DROP PARTITION p1, FORCE`).
        // Strip trailing online DDL options (e.g. `p2 ALGORITHM=INPLACE LOCK=NONE`) before checking
        // whether the remaining token is a single partition identifier.
        if let Some(prev) = merged_parts.last_mut() {
            if is_partition_drop_or_truncate_clause(prev) && !is_pure_table_options_clause(t) {
                let cleaned_t = strip_unsupported_tokens_outside_quotes(t, false);
                let cleaned_t = cleaned_t.trim();
                if is_single_sql_ident(cleaned_t) && !is_pure_table_options_clause(cleaned_t) {
                    prev.push_str(", ");
                    prev.push_str(cleaned_t);
                    continue;
                }
            }
        }
        merged_parts.push(t.to_string());
    }

    let mut kept_clauses: Vec<String> = Vec::new();
    let mut partition_sqls: Vec<String> = Vec::new();
    let mut stripped_any_benign = false;

    for clause in merged_parts {
        if let Some(expanded) = try_expand_paren_add_columns(&clause) {
            if expanded.is_empty() {
                stripped_any_benign = true;
            } else {
                for item in expanded {
                    kept_clauses.push(clean_alter_subclause(&item));
                }
            }
            continue;
        }
        if is_partition_drop_or_truncate_clause(&clause) {
            let cleaned_part = strip_unsupported_tokens_outside_quotes(&clause, false)
                .trim()
                .to_string();
            partition_sqls.push(format!("{} {}", header_sql, cleaned_part));
            continue;
        }
        if is_benign_noop_alter_clause(&clause) {
            stripped_any_benign = true;
            continue;
        }
        let cleaned = clean_alter_subclause(&clause);
        if !cleaned.is_empty() {
            kept_clauses.push(cleaned);
        }
    }

    let remaining_sql = if !kept_clauses.is_empty() {
        Some(format!("{} {}", header_sql, kept_clauses.join(", ")))
    } else {
        None
    };

    let benign_noop_target =
        if remaining_sql.is_none() && partition_sqls.is_empty() && stripped_any_benign {
            Some((sdb, stbl))
        } else {
            None
        };

    PreprocessedAlterPlan {
        sql: remaining_sql,
        partition_sqls,
        benign_noop_target,
    }
}
