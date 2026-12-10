use super::*;

/// Arbitrary-precision decimal value for exact SQL-aligned comparisons in `RowFilterExpr`
/// without `f64` 53-bit mantissa truncation or `i128` overflow (ENG-P1-8).
#[derive(Debug, Clone, PartialEq, Eq)]
struct ExactDecimal {
    neg: bool,
    /// Normalized integer digits without leading zeros (empty represents 0).
    int_digits: String,
    /// Normalized fractional digits without trailing zeros.
    frac_digits: String,
}

impl ExactDecimal {
    fn from_i128(v: i128) -> Self {
        if v == 0 {
            return Self {
                neg: false,
                int_digits: String::new(),
                frac_digits: String::new(),
            };
        }
        let neg = v < 0;
        let mag = v.unsigned_abs().to_string();
        Self {
            neg,
            int_digits: mag,
            frac_digits: String::new(),
        }
    }

    fn from_u64(v: u64) -> Self {
        if v == 0 {
            Self {
                neg: false,
                int_digits: String::new(),
                frac_digits: String::new(),
            }
        } else {
            Self {
                neg: false,
                int_digits: v.to_string(),
                frac_digits: String::new(),
            }
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        let (neg, body) = if let Some(rest) = s.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = s.strip_prefix('+') {
            (false, rest)
        } else {
            (false, s)
        };
        if body.is_empty() {
            return None;
        }
        let (int_raw, frac_raw) = match body.split_once('.') {
            Some((i, f)) => {
                if f.contains('.') {
                    return None;
                }
                (i, f)
            }
            None => (body, ""),
        };
        if int_raw.is_empty() && frac_raw.is_empty() {
            return None;
        }
        if !int_raw.bytes().all(|b| b.is_ascii_digit())
            || !frac_raw.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let int_digits = int_raw.trim_start_matches('0').to_string();
        let frac_digits = frac_raw.trim_end_matches('0').to_string();
        let is_zero = int_digits.is_empty() && frac_digits.is_empty();
        Some(Self {
            neg: if is_zero { false } else { neg },
            int_digits,
            frac_digits,
        })
    }

    fn cmp_magnitude(&self, other: &Self) -> std::cmp::Ordering {
        self.int_digits
            .len()
            .cmp(&other.int_digits.len())
            .then_with(|| self.int_digits.cmp(&other.int_digits))
            .then_with(|| self.frac_digits.cmp(&other.frac_digits))
    }

    fn to_f64(&self) -> Option<f64> {
        let sign = if self.neg { "-" } else { "" };
        let int_part = if self.int_digits.is_empty() {
            "0"
        } else {
            self.int_digits.as_str()
        };
        let repr = if self.frac_digits.is_empty() {
            format!("{}{}", sign, int_part)
        } else {
            format!("{}{}.{}", sign, int_part, self.frac_digits)
        };
        repr.parse::<f64>().ok()
    }
}

impl Ord for ExactDecimal {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self.neg, other.neg) {
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (false, false) => self.cmp_magnitude(other),
            (true, true) => other.cmp_magnitude(self),
        }
    }
}

impl PartialOrd for ExactDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, PartialEq)]
enum FilterLit {
    Null,
    Bool(bool),
    Int(i128),
    Decimal(ExactDecimal),
    Float(f64),
    Str(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone)]
enum FilterNode {
    And(Box<FilterNode>, Box<FilterNode>),
    Or(Box<FilterNode>, Box<FilterNode>),
    Not(Box<FilterNode>),
    Cmp { col: String, op: CmpOp, lit: FilterLit },
    IsNull { col: String, negated: bool },
    InList { col: String, negated: bool, items: Vec<FilterLit> },
}

#[derive(Debug, Clone, PartialEq)]
enum FilterTok {
    Ident(String),
    Str(String),
    Number(String),
    LParen,
    RParen,
    Comma,
    Op(CmpOp),
    And,
    Or,
    Not,
    Is,
    Null,
    In,
    True,
    False,
}

/// Strictly-parsed SQL `WHERE` predicate evaluated in-memory on realtime CDC rows (P0-8).
/// Rejects unsupported SQL constructs (functions, subqueries, joins) fail-fast at startup
/// rather than silently ignoring `where_filter` during incremental sync.
#[derive(Debug, Clone)]
pub struct RowFilterExpr {
    root: FilterNode,
    referenced_columns: Vec<String>,
}

impl RowFilterExpr {
    pub fn parse(sql_where: &str) -> Result<Self> {
        let trimmed = sql_where.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("empty where_filter expression"));
        }
        let tokens = tokenize_filter(trimmed)?;
        let mut idx = 0usize;
        let root = parse_or(&tokens, &mut idx)?;
        if idx != tokens.len() {
            return Err(anyhow!(
                "unsupported or trailing tokens in realtime where_filter {:?} at token {:?}",
                trimmed,
                tokens[idx]
            ));
        }
        let mut cols = Vec::new();
        collect_filter_cols(&root, &mut cols);
        Ok(Self {
            root,
            referenced_columns: cols,
        })
    }

    pub fn referenced_columns(&self) -> &[String] {
        &self.referenced_columns
    }

    /// Evaluates the filter against a `RowRecord`.
    /// Returns `None` if any referenced column is absent from `row` (e.g. `MINIMAL` partial row),
    /// allowing the caller to fail-fast rather than silently guessing.
    pub fn eval(&self, row: &RowRecord) -> Option<bool> {
        eval_filter_node(&self.root, row)
    }
}

fn collect_filter_cols(node: &FilterNode, out: &mut Vec<String>) {
    let mut push_unique = |c: &str| {
        if !out.iter().any(|x| x.eq_ignore_ascii_case(c)) {
            out.push(c.to_string());
        }
    };
    match node {
        FilterNode::And(a, b) | FilterNode::Or(a, b) => {
            collect_filter_cols(a, out);
            collect_filter_cols(b, out);
        }
        FilterNode::Not(inner) => collect_filter_cols(inner, out),
        FilterNode::Cmp { col, .. }
        | FilterNode::IsNull { col, .. }
        | FilterNode::InList { col, .. } => push_unique(col),
    }
}

fn tokenize_filter(input: &str) -> Result<Vec<FilterTok>> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                out.push(FilterTok::LParen);
                i += 1;
            }
            b')' => {
                out.push(FilterTok::RParen);
                i += 1;
            }
            b',' => {
                out.push(FilterTok::Comma);
                i += 1;
            }
            b'=' => {
                out.push(FilterTok::Op(CmpOp::Eq));
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push(FilterTok::Op(CmpOp::Ne));
                i += 2;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    out.push(FilterTok::Op(CmpOp::Le));
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    out.push(FilterTok::Op(CmpOp::Ne));
                    i += 2;
                } else {
                    out.push(FilterTok::Op(CmpOp::Lt));
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    out.push(FilterTok::Op(CmpOp::Ge));
                    i += 2;
                } else {
                    out.push(FilterTok::Op(CmpOp::Gt));
                    i += 1;
                }
            }
            b'\'' | b'"' => {
                let quote = b;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        // Advance by full UTF-8 char length so `\中` never slices mid-codepoint and panics
                        let next_ch = input[i + 1..].chars().next().unwrap();
                        match next_ch {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            '0' => s.push('\0'),
                            other => s.push(other),
                        }
                        i += 1 + next_ch.len_utf8();
                    } else if bytes[i] == quote {
                        if i + 1 < bytes.len() && bytes[i + 1] == quote {
                            s.push(quote as char);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(anyhow!("unterminated string literal in where_filter"));
                }
                out.push(FilterTok::Str(s));
            }
            b'`' => {
                i += 1;
                let mut id = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'`' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                            id.push('`');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next().unwrap();
                        id.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed || id.is_empty() {
                    return Err(anyhow!("unterminated backtick identifier in where_filter"));
                }
                out.push(FilterTok::Ident(id));
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                if bytes[i] == b'-' {
                    i += 1;
                }
                let mut has_digit = false;
                let mut has_dot = false;
                while i < bytes.len() {
                    if bytes[i].is_ascii_digit() {
                        has_digit = true;
                        i += 1;
                    } else if bytes[i] == b'.' && !has_dot {
                        has_dot = true;
                        i += 1;
                    } else {
                        break;
                    }
                }
                if !has_digit {
                    return Err(anyhow!("invalid numeric token in where_filter at '{}'", &input[start..]));
                }
                out.push(FilterTok::Number(input[start..i].to_string()));
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
                {
                    i += 1;
                }
                let word = &input[start..i];
                let tok = match word.to_ascii_uppercase().as_str() {
                    "AND" => FilterTok::And,
                    "OR" => FilterTok::Or,
                    "NOT" => FilterTok::Not,
                    "IS" => FilterTok::Is,
                    "NULL" => FilterTok::Null,
                    "IN" => FilterTok::In,
                    "TRUE" => FilterTok::True,
                    "FALSE" => FilterTok::False,
                    _ => {
                        let col_name = word.rsplit('.').next().unwrap_or(word).to_string();
                        FilterTok::Ident(col_name)
                    }
                };
                out.push(tok);
            }
            _ => {
                return Err(anyhow!(
                    "unsupported character '{}' in realtime where_filter {:?}",
                    input[i..].chars().next().unwrap_or('?'),
                    input
                ));
            }
        }
    }
    Ok(out)
}

fn parse_or(tokens: &[FilterTok], idx: &mut usize) -> Result<FilterNode> {
    let mut left = parse_and(tokens, idx)?;
    while matches!(tokens.get(*idx), Some(FilterTok::Or)) {
        *idx += 1;
        let right = parse_and(tokens, idx)?;
        left = FilterNode::Or(Box::new(left), Box::new(right));
    }
    Ok(left)
}

fn parse_and(tokens: &[FilterTok], idx: &mut usize) -> Result<FilterNode> {
    let mut left = parse_not(tokens, idx)?;
    while matches!(tokens.get(*idx), Some(FilterTok::And)) {
        *idx += 1;
        let right = parse_not(tokens, idx)?;
        left = FilterNode::And(Box::new(left), Box::new(right));
    }
    Ok(left)
}

fn parse_not(tokens: &[FilterTok], idx: &mut usize) -> Result<FilterNode> {
    if matches!(tokens.get(*idx), Some(FilterTok::Not)) {
        *idx += 1;
        let inner = parse_not(tokens, idx)?;
        return Ok(FilterNode::Not(Box::new(inner)));
    }
    parse_primary(tokens, idx)
}

fn parse_lit(tokens: &[FilterTok], idx: &mut usize) -> Result<FilterLit> {
    match tokens.get(*idx) {
        Some(FilterTok::Null) => {
            *idx += 1;
            Ok(FilterLit::Null)
        }
        Some(FilterTok::True) => {
            *idx += 1;
            Ok(FilterLit::Bool(true))
        }
        Some(FilterTok::False) => {
            *idx += 1;
            Ok(FilterLit::Bool(false))
        }
        Some(FilterTok::Str(s)) => {
            let v = s.clone();
            *idx += 1;
            Ok(FilterLit::Str(v))
        }
        Some(FilterTok::Number(n)) => {
            let s = n.clone();
            *idx += 1;
            if let Ok(iv) = s.parse::<i128>() {
                Ok(FilterLit::Int(iv))
            } else if let Some(dv) = ExactDecimal::parse(&s) {
                Ok(FilterLit::Decimal(dv))
            } else if let Ok(fv) = s.parse::<f64>() {
                Ok(FilterLit::Float(fv))
            } else {
                Err(anyhow!("invalid number literal '{}' in where_filter", s))
            }
        }
        other => Err(anyhow!("expected literal value in where_filter, found {:?}", other)),
    }
}

fn parse_primary(tokens: &[FilterTok], idx: &mut usize) -> Result<FilterNode> {
    if matches!(tokens.get(*idx), Some(FilterTok::LParen)) {
        *idx += 1;
        let node = parse_or(tokens, idx)?;
        if !matches!(tokens.get(*idx), Some(FilterTok::RParen)) {
            return Err(anyhow!("missing closing ')' in where_filter"));
        }
        *idx += 1;
        return Ok(node);
    }
    let col = match tokens.get(*idx) {
        Some(FilterTok::Ident(c)) => {
            let name = c.clone();
            *idx += 1;
            name
        }
        other => {
            return Err(anyhow!(
                "expected column name in realtime where_filter, found {:?}",
                other
            ))
        }
    };
    match tokens.get(*idx) {
        Some(FilterTok::Op(op)) => {
            let op = *op;
            *idx += 1;
            let lit = parse_lit(tokens, idx)?;
            Ok(FilterNode::Cmp { col, op, lit })
        }
        Some(FilterTok::Is) => {
            *idx += 1;
            let negated = if matches!(tokens.get(*idx), Some(FilterTok::Not)) {
                *idx += 1;
                true
            } else {
                false
            };
            if !matches!(tokens.get(*idx), Some(FilterTok::Null)) {
                return Err(anyhow!("expected NULL after IS [NOT] in where_filter"));
            }
            *idx += 1;
            Ok(FilterNode::IsNull { col, negated })
        }
        Some(FilterTok::Not) if matches!(tokens.get(*idx + 1), Some(FilterTok::In)) => {
            *idx += 2;
            let items = parse_in_list(tokens, idx)?;
            Ok(FilterNode::InList {
                col,
                negated: true,
                items,
            })
        }
        Some(FilterTok::In) => {
            *idx += 1;
            let items = parse_in_list(tokens, idx)?;
            Ok(FilterNode::InList {
                col,
                negated: false,
                items,
            })
        }
        other => Err(anyhow!(
            "unsupported operator {:?} after column '{}' in realtime where_filter",
            other,
            col
        )),
    }
}

fn parse_in_list(tokens: &[FilterTok], idx: &mut usize) -> Result<Vec<FilterLit>> {
    if !matches!(tokens.get(*idx), Some(FilterTok::LParen)) {
        return Err(anyhow!("expected '(' after IN in where_filter"));
    }
    *idx += 1;
    let mut items = Vec::new();
    loop {
        items.push(parse_lit(tokens, idx)?);
        if matches!(tokens.get(*idx), Some(FilterTok::Comma)) {
            *idx += 1;
            continue;
        }
        break;
    }
    if !matches!(tokens.get(*idx), Some(FilterTok::RParen)) {
        return Err(anyhow!("missing closing ')' in IN (...) list in where_filter"));
    }
    *idx += 1;
    Ok(items)
}

fn cell_as_exact_decimal(cell: &CellValue) -> Option<ExactDecimal> {
    match cell {
        CellValue::Bool(b) => Some(ExactDecimal::from_i128(if *b { 1 } else { 0 })),
        CellValue::Int(i) => Some(ExactDecimal::from_i128(*i as i128)),
        CellValue::UInt(u) => Some(ExactDecimal::from_u64(*u)),
        CellValue::Decimal(s) | CellValue::String(s) => ExactDecimal::parse(s),
        _ => None,
    }
}

fn is_numeric_cell(cell: &CellValue) -> bool {
    matches!(
        cell,
        CellValue::Bool(_)
            | CellValue::Int(_)
            | CellValue::UInt(_)
            | CellValue::Float(_)
            | CellValue::Decimal(_)
    )
}

fn cell_as_f64(cell: &CellValue) -> Option<f64> {
    match cell {
        CellValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        CellValue::Int(i) => Some(*i as f64),
        CellValue::UInt(u) => Some(*u as f64),
        CellValue::Float(f) => f.is_finite().then_some(*f),
        CellValue::Decimal(s) | CellValue::String(s) => {
            s.trim().parse::<f64>().ok().filter(|f| f.is_finite())
        }
        _ => None,
    }
}

/// Parses ISO 8601 date / datetime / RFC3339 strings into UTC microseconds for chronological
/// ordering (avoiding lexicographical bugs on fractional seconds, `T` vs space, or timezone offsets).
fn parse_iso_temporal_micros(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() < 10 || s.as_bytes().get(4) != Some(&b'-') || s.as_bytes().get(7) != Some(&b'-') {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_micros());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(ndt.and_utc().timestamp_micros());
        }
    }
    if s.len() == 10 {
        if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            return nd.and_hms_opt(0, 0, 0).map(|dt| dt.and_utc().timestamp_micros());
        }
    }
    None
}

fn compare_cell_to_lit(cell: &CellValue, lit: &FilterLit) -> Option<std::cmp::Ordering> {
    if cell.is_null() || matches!(lit, FilterLit::Null) {
        return None;
    }
    match lit {
        FilterLit::Null => None,
        FilterLit::Bool(b) => {
            let rhs = ExactDecimal::from_i128(if *b { 1 } else { 0 });
            if let Some(lv) = cell_as_exact_decimal(cell) {
                Some(lv.cmp(&rhs))
            } else {
                cell_as_f64(cell)?.partial_cmp(&(if *b { 1.0 } else { 0.0 }))
            }
        }
        FilterLit::Int(iv) => {
            let rhs = ExactDecimal::from_i128(*iv);
            if let Some(lv) = cell_as_exact_decimal(cell) {
                Some(lv.cmp(&rhs))
            } else {
                cell_as_f64(cell)?.partial_cmp(&(*iv as f64))
            }
        }
        FilterLit::Decimal(dv) => {
            if let Some(lv) = cell_as_exact_decimal(cell) {
                Some(lv.cmp(dv))
            } else {
                cell_as_f64(cell)?.partial_cmp(&dv.to_f64()?)
            }
        }
        FilterLit::Float(fv) => cell_as_f64(cell)?.partial_cmp(fv),
        FilterLit::Str(rs) => {
            // Align with MySQL SQL semantics: comparing a numeric column against a numeric string
            // literal (e.g. `10 > '9'`) performs numeric comparison instead of lexicographical (ENG-P1-8 / ENG-18).
            if is_numeric_cell(cell) {
                if let (Some(lv), Some(rv)) = (cell_as_exact_decimal(cell), ExactDecimal::parse(rs))
                {
                    return Some(lv.cmp(&rv));
                }
                if let (Some(lf), Ok(rf)) = (cell_as_f64(cell), rs.trim().parse::<f64>()) {
                    if lf.is_finite() && rf.is_finite() {
                        return lf.partial_cmp(&rf);
                    }
                }
                // Reject non-finite ("inf", "infinity", "nan") and non-numeric strings against
                // numeric cells without falling back to lexicographical ordering.
                return None;
            }
            let ls = cell.to_display_string()?;
            if let (Some(lt), Some(rt)) =
                (parse_iso_temporal_micros(&ls), parse_iso_temporal_micros(rs))
            {
                return Some(lt.cmp(&rt));
            }
            // Align with MySQL default case-insensitive collation (`_ci`) so snapshot SQL
            // filtering and in-memory incremental filtering evaluate identically (P0-8).
            Some(ls.to_lowercase().cmp(&rs.to_lowercase()))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriBool {
    True,
    False,
    Unknown,
}

fn eval_filter_node_tri(node: &FilterNode, row: &RowRecord) -> Option<TriBool> {
    match node {
        FilterNode::And(a, b) => {
            let ra = eval_filter_node_tri(a, row)?;
            let rb = eval_filter_node_tri(b, row)?;
            Some(match (ra, rb) {
                (TriBool::False, _) | (_, TriBool::False) => TriBool::False,
                (TriBool::True, TriBool::True) => TriBool::True,
                _ => TriBool::Unknown,
            })
        }
        FilterNode::Or(a, b) => {
            let ra = eval_filter_node_tri(a, row)?;
            let rb = eval_filter_node_tri(b, row)?;
            Some(match (ra, rb) {
                (TriBool::True, _) | (_, TriBool::True) => TriBool::True,
                (TriBool::False, TriBool::False) => TriBool::False,
                _ => TriBool::Unknown,
            })
        }
        FilterNode::Not(inner) => Some(match eval_filter_node_tri(inner, row)? {
            TriBool::True => TriBool::False,
            TriBool::False => TriBool::True,
            TriBool::Unknown => TriBool::Unknown,
        }),
        FilterNode::IsNull { col, negated } => {
            let cell = row.get(col)?;
            let res = if *negated { !cell.is_null() } else { cell.is_null() };
            Some(if res { TriBool::True } else { TriBool::False })
        }
        FilterNode::Cmp { col, op, lit } => {
            let cell = row.get(col)?;
            let Some(ord) = compare_cell_to_lit(cell, lit) else {
                return Some(TriBool::Unknown);
            };
            let matched = match op {
                CmpOp::Eq => ord == std::cmp::Ordering::Equal,
                CmpOp::Ne => ord != std::cmp::Ordering::Equal,
                CmpOp::Lt => ord == std::cmp::Ordering::Less,
                CmpOp::Le => ord != std::cmp::Ordering::Greater,
                CmpOp::Gt => ord == std::cmp::Ordering::Greater,
                CmpOp::Ge => ord != std::cmp::Ordering::Less,
            };
            Some(if matched { TriBool::True } else { TriBool::False })
        }
        FilterNode::InList { col, negated, items } => {
            let cell = row.get(col)?;
            if cell.is_null() {
                return Some(TriBool::Unknown);
            }
            let mut has_unknown = false;
            let mut matched = false;
            for it in items {
                match compare_cell_to_lit(cell, it) {
                    Some(std::cmp::Ordering::Equal) => {
                        matched = true;
                        break;
                    }
                    Some(_) => {}
                    None => has_unknown = true,
                }
            }
            if matched {
                Some(if *negated { TriBool::False } else { TriBool::True })
            } else if has_unknown {
                Some(TriBool::Unknown)
            } else {
                Some(if *negated { TriBool::True } else { TriBool::False })
            }
        }
    }
}

fn eval_filter_node(node: &FilterNode, row: &RowRecord) -> Option<bool> {
    eval_filter_node_tri(node, row).map(|tb| tb == TriBool::True)
}
