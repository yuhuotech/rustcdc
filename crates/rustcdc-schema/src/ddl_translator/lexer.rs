pub(super) fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Strips leading `/* ... */` block comments (preserving MySQL conditional `/*!...*/` comments),
/// `-- ...` line comments, and `# ...` line comments.
pub(super) fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if s.starts_with("/*") && !s.starts_with("/*!") {
            if let Some(end) = s[2..].find("*/") {
                s = &s[2 + end + 2..];
                continue;
            }
            break;
        }
        if s.starts_with("--") {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        if s.starts_with('#') {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        break;
    }
    s.trim()
}

/// Strips non-conditional SQL comments (`-- ...`, `# ...`, `/* ... */` excluding `/*!...*/`
/// and `/*+...*/`) strictly outside single/double/backtick quoted literals.
pub(super) fn strip_non_conditional_comments(s: &str) -> String {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    let mut quote: Option<u8> = None;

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
        if b == b'#' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push(' ');
            continue;
        }
        if b == b'-'
            && i + 1 < len
            && bytes[i + 1] == b'-'
            && (i + 2 == len || bytes[i + 2].is_ascii_whitespace())
        {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push(' ');
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let preserve = i + 2 < len && matches!(bytes[i + 2], b'!' | b'+');
            if !preserve {
                i += 2;
                while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(len);
                out.push(' ');
                continue;
            }
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

pub(super) fn skip_ws(s: &str, mut i: usize) -> usize {
    let bytes = s.as_bytes();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

/// Reads an ASCII keyword/identifier token at `pos`, returning `(token, next_pos)`.
pub(super) fn read_word_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    let i = skip_ws(s, pos);
    let bytes = s.as_bytes();
    if i >= bytes.len() {
        return None;
    }
    if !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return None;
    }
    let mut end = i + 1;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_' || bytes[end] == b'$')
    {
        end += 1;
    }
    Some((&s[i..end], end))
}

/// Reads an unquoted, backtick-quoted, or double-quoted SQL identifier at `pos`.
pub(super) fn read_sql_ident_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    let i = skip_ws(s, pos);
    let bytes = s.as_bytes();
    if i >= bytes.len() {
        return None;
    }
    let b = bytes[i];
    if b == b'`' || b == b'"' {
        let q = b;
        let mut j = i + 1;
        while j < bytes.len() {
            if bytes[j] == q {
                if j + 1 < bytes.len() && bytes[j + 1] == q {
                    j += 2;
                    continue;
                }
                return Some((&s[i..=j], j + 1));
            }
            j += 1;
        }
        return None;
    }
    if bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$') {
        let mut j = i + 1;
        while j < bytes.len()
            && (bytes[j].is_ascii_alphanumeric() || matches!(bytes[j], b'_' | b'$'))
        {
            j += 1;
        }
        return Some((&s[i..j], j));
    }
    None
}

/// Reads a single- or double-quoted SQL string literal at `pos`.
pub(super) fn read_quoted_literal_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    let i = skip_ws(s, pos);
    let bytes = s.as_bytes();
    if i >= bytes.len() || !matches!(bytes[i], b'\'' | b'"') {
        return None;
    }
    let q = bytes[i];
    let mut j = i + 1;
    while j < bytes.len() {
        if bytes[j] == b'\\' && j + 1 < bytes.len() {
            j += 2;
            continue;
        }
        if bytes[j] == q {
            if j + 1 < bytes.len() && bytes[j + 1] == q {
                j += 2;
                continue;
            }
            return Some((&s[i..=j], j + 1));
        }
        j += 1;
    }
    None
}

/// Reads an unsigned integer literal at `pos`.
pub(super) fn read_uint_at(s: &str, pos: usize) -> Option<(&str, usize)> {
    let i = skip_ws(s, pos);
    let bytes = s.as_bytes();
    if i >= bytes.len() || !bytes[i].is_ascii_digit() {
        return None;
    }
    let mut j = i + 1;
    while j < bytes.len() && bytes[j].is_ascii_digit() {
        j += 1;
    }
    Some((&s[i..j], j))
}

pub(super) fn is_single_sql_ident(s: &str) -> bool {
    let t = s.trim();
    if let Some((_, end)) = read_sql_ident_at(t, 0) {
        skip_ws(t, end) == t.len()
    } else {
        false
    }
}

/// Splits `s` on commas at parenthesis depth 0 strictly outside single/double/backtick quotes.
pub(super) fn split_top_level_commas(s: &str) -> Vec<String> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;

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
            b',' if depth == 0 => {
                out.push(s[start..i].trim().to_string());
                i += 1;
                start = i;
            }
            _ => {
                i += 1;
            }
        }
    }
    if start < len {
        let tail = s[start..].trim();
        if !tail.is_empty() {
            out.push(tail.to_string());
        }
    }
    out
}
