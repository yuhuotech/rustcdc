//! Shared pure-Rust offline splitting, table-pattern expansion, hook SQL AST validation,
//! numeric overflow protection, and character-encoding utilities inspired by Alibaba DataX.

use anyhow::{anyhow, Result};
use chrono::{NaiveDate, NaiveDateTime, TimeDelta};
use encoding_rs::Encoding;
use rustcdc_protocol::EngineType;
use sqlparser::dialect::{GenericDialect, MsSqlDialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
use std::collections::VecDeque;

/// Default DataX-style oversplit factor when `concurrency > 1` so skewed/sparse PK ranges
/// finish cleanly via work-stealing without a single long-tail split stalling all other workers.
pub const DEFAULT_SPLIT_FACTOR: u32 = 5;

/// Computes effective split count given requested concurrency and optional `split_factor`.
/// - When `concurrency <= 1`, returns `1` unless `split_factor` explicitly requests > 1.
/// - When `concurrency > 1`, defaults to `concurrency * 5` (capped safely at 1024).
/// - Setting `split_factor = Some(1)` explicitly disables oversplitting (useful for Hive/file sinks).
pub fn effective_split_count(concurrency: u32, split_factor: Option<u32>) -> u32 {
    let conc = concurrency.max(1);
    let factor = match split_factor {
        Some(f) => f.clamp(1, 64),
        None => {
            if conc > 1 {
                DEFAULT_SPLIT_FACTOR
            } else {
                1
            }
        }
    };
    conc.saturating_mul(factor).clamp(1, 1024)
}

/// Splits an inclusive `[min, max]` `i128` range into at most `chunks` contiguous boundaries.
/// Returned slices represent half-open `[lo, hi)` except the final slice which is inclusive `[lo, max]`.
/// Uses `i128` throughout so full-range `i64` / unsigned `u64` snowflake IDs never overflow.
pub fn split_i128_range(min: i128, max: i128, chunks: usize) -> Vec<(i128, i128, bool)> {
    let target = chunks.max(1);
    if min >= max || target == 1 {
        return vec![(min, max, true)];
    }
    let span: u128 = min.abs_diff(max);
    let eff_chunks = (target as u128).min(span + 1).max(1);
    let base_step = (span + 1) / eff_chunks;
    let rem = (span + 1) % eff_chunks;

    let mut out = Vec::with_capacity(eff_chunks as usize);
    let mut cur = min;
    for i in 0..eff_chunks {
        let width = base_step + if i < rem { 1 } else { 0 };
        let is_last = i + 1 == eff_chunks;
        if is_last {
            out.push((cur, max, true));
        } else {
            let next = cur.saturating_add(width as i128);
            out.push((cur, next, false));
            cur = next;
        }
    }
    out
}

/// Splits an ASCII string `[min, max]` range (e.g. UUIDs, order codes, hex IDs) into up to `chunks`
/// lexicographical intervals using arbitrary-precision base-128 arithmetic (zero external BigInt deps).
/// Returns `(lo, hi, is_last_inclusive)`.
pub fn split_ascii_string_range(
    min: &str,
    max: &str,
    chunks: usize,
) -> Result<Vec<(String, String, bool)>> {
    let target = chunks.max(1);
    if min >= max || target == 1 {
        return Ok(vec![(min.to_string(), max.to_string(), true)]);
    }
    if !min.is_ascii() || !max.is_ascii() {
        return Err(anyhow!(
            "ASCII string split requires pure ASCII bounds (got non-ASCII '{}'..='{}')",
            min,
            max
        ));
    }

    // Pad both strings on the right with NUL (0x00) to equal byte length, capped to 64 bytes
    // for prefix arithmetic (UUIDs are 36 bytes, SHA-256 hex is 64 bytes).
    let max_len = min.len().max(max.len()).min(64);
    let mut a_digits = vec![0u8; max_len];
    let mut b_digits = vec![0u8; max_len];
    for (i, &b) in min.as_bytes().iter().take(max_len).enumerate() {
        a_digits[i] = b & 0x7f;
    }
    for (i, &b) in max.as_bytes().iter().take(max_len).enumerate() {
        b_digits[i] = b & 0x7f;
    }
    if a_digits >= b_digits {
        return Ok(vec![(min.to_string(), max.to_string(), true)]);
    }

    let diff = big128_sub(&b_digits, &a_digits);
    let (step, _rem) = big128_div_u64(&diff, target as u64);
    if step.iter().all(|&d| d == 0) {
        return Ok(vec![(min.to_string(), max.to_string(), true)]);
    }

    let mut boundaries: Vec<String> = Vec::with_capacity(target + 1);
    boundaries.push(min.to_string());
    let mut cur = a_digits;
    for _ in 1..target {
        cur = big128_add(&cur, &step);
        if cur >= b_digits {
            break;
        }
        let s = big128_to_ascii_string(&cur);
        if boundaries
            .last()
            .map(|prev| prev.as_str() < s.as_str())
            .unwrap_or(true)
            && s.as_str() < max
        {
            boundaries.push(s);
        }
    }
    boundaries.push(max.to_string());

    let mut out = Vec::with_capacity(boundaries.len().saturating_sub(1));
    for i in 0..boundaries.len().saturating_sub(1) {
        let is_last = i + 2 == boundaries.len();
        out.push((boundaries[i].clone(), boundaries[i + 1].clone(), is_last));
    }
    if out.is_empty() {
        out.push((min.to_string(), max.to_string(), true));
    }
    Ok(out)
}

fn big128_sub(a: &[u8], b: &[u8]) -> Vec<u8> {
    let n = a.len();
    let mut out = vec![0u8; n];
    let mut borrow: i16 = 0;
    for i in (0..n).rev() {
        let mut d = a[i] as i16 - b[i] as i16 - borrow;
        if d < 0 {
            d += 128;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out[i] = d as u8;
    }
    out
}

fn big128_add(a: &[u8], b: &[u8]) -> Vec<u8> {
    let n = a.len();
    let mut out = vec![0u8; n];
    let mut carry: u16 = 0;
    for i in (0..n).rev() {
        let s = a[i] as u16 + b[i] as u16 + carry;
        out[i] = (s % 128) as u8;
        carry = s / 128;
    }
    out
}

fn big128_div_u64(a: &[u8], divisor: u64) -> (Vec<u8>, u64) {
    let mut q = vec![0u8; a.len()];
    let mut rem: u64 = 0;
    for (i, &digit) in a.iter().enumerate() {
        let cur = rem * 128 + digit as u64;
        q[i] = (cur / divisor) as u8;
        rem = cur % divisor;
    }
    (q, rem)
}

fn big128_to_ascii_string(digits: &[u8]) -> String {
    let trimmed_len = digits
        .iter()
        .rposition(|&d| d != 0)
        .map(|i| i + 1)
        .unwrap_or(0);
    let mut bytes = Vec::with_capacity(trimmed_len);
    for &d in &digits[..trimmed_len] {
        // Clamp control chars / quotes softly to printable ASCII range if a boundary lands on 0x00..0x1f
        let safe = if d < 0x20 { 0x20 } else if d > 0x7e { 0x7e } else { d };
        bytes.push(safe);
    }
    String::from_utf8(bytes).unwrap_or_default()
}

/// Parses a SQL/ISO timestamp or date string into a `NaiveDateTime` and tracks whether it was date-only.
fn parse_sql_temporal(raw: &str) -> Option<(NaiveDateTime, bool)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Some((dt.naive_utc(), false));
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y/%m/%d %H:%M:%S%.f",
        "%Y/%m/%d %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some((ndt, false));
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .or_else(|_| NaiveDate::parse_from_str(trimmed, "%Y/%m/%d"))
    {
        return d.and_hms_opt(0, 0, 0).map(|dt| (dt, true));
    }
    None
}

/// Splits a `[min_raw, max_raw]` SQL timestamp/date range evenly in microseconds while
/// **preserving the exact original full-precision `max_raw` on the final split upper bound**
/// (preventing sub-second truncation data loss, mirroring DataX `RangeSplitUtil.java:132-133`).
pub fn split_timestamp_range(
    min_raw: &str,
    max_raw: &str,
    chunks: usize,
) -> Result<Vec<(String, String, bool)>> {
    let target = chunks.max(1);
    let (min_dt, is_date_only_min) = parse_sql_temporal(min_raw)
        .ok_or_else(|| anyhow!("无法解析切分下界时间 '{}'", min_raw))?;
    let (max_dt, is_date_only_max) = parse_sql_temporal(max_raw)
        .ok_or_else(|| anyhow!("无法解析切分上界时间 '{}'", max_raw))?;
    let is_date_only = is_date_only_min && is_date_only_max;

    let min_us = min_dt.and_utc().timestamp_micros();
    let max_us = max_dt.and_utc().timestamp_micros();
    if min_us >= max_us || target == 1 {
        return Ok(vec![(min_raw.to_string(), max_raw.to_string(), true)]);
    }

    let span_us = (max_us - min_us) as u128;
    let step_us = (span_us / target as u128).max(if is_date_only { 86_400_000_000 } else { 1 });

    let mut boundaries: Vec<String> = Vec::with_capacity(target + 1);
    boundaries.push(min_raw.to_string());
    let mut cur_dt = min_dt;
    for _ in 1..target {
        let next_dt = cur_dt + TimeDelta::microseconds(step_us as i64);
        if next_dt >= max_dt {
            break;
        }
        let formatted = if is_date_only {
            next_dt.format("%Y-%m-%d").to_string()
        } else if next_dt.and_utc().timestamp_subsec_micros() == 0 {
            next_dt.format("%Y-%m-%d %H:%M:%S").to_string()
        } else {
            next_dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
        };
        if boundaries
            .last()
            .map(|prev| prev.as_str() < formatted.as_str())
            .unwrap_or(true)
        {
            boundaries.push(formatted);
        }
        cur_dt = next_dt;
    }
    // Always preserve exact original full-precision `max_raw` as the final upper bound.
    boundaries.push(max_raw.to_string());

    let mut out = Vec::with_capacity(boundaries.len().saturating_sub(1));
    for i in 0..boundaries.len().saturating_sub(1) {
        let is_last = i + 2 == boundaries.len();
        out.push((boundaries[i].clone(), boundaries[i + 1].clone(), is_last));
    }
    if out.is_empty() {
        out.push((min_raw.to_string(), max_raw.to_string(), true));
    }
    Ok(out)
}

/// Expands a DataX-style sharded table pattern such as:
/// - `"orders_[00-63]"` -> `["orders_00", "orders_01", ..., "orders_63"]` (preserves leading zeros)
/// - `"t1, t2, t_[0-2]"` -> `["t1", "t2", "t_0", "t_1", "t_2"]`
/// - `"orders"` -> `["orders"]`
/// Rejects malformed ranges or expansions exceeding `max_tables` (4096) to prevent OOM.
pub fn expand_table_pattern(pattern: &str) -> Result<Vec<String>> {
    const MAX_EXPANDED: usize = 4096;
    let trimmed = pattern.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut results = Vec::new();
    for raw_part in trimmed.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        let expanded = expand_single_bracket_pattern(part, MAX_EXPANDED)?;
        if results.len() + expanded.len() > MAX_EXPANDED {
            return Err(anyhow!(
                "分表模式 '{}' 展开后的表数量超过安全上限 ({})",
                pattern,
                MAX_EXPANDED
            ));
        }
        results.extend(expanded);
    }
    Ok(results)
}

fn expand_single_bracket_pattern(expr: &str, max_items: usize) -> Result<Vec<String>> {
    let Some(open) = expr.find('[') else {
        return Ok(vec![expr.to_string()]);
    };
    let Some(rel_close) = expr[open + 1..].find(']') else {
        return Err(anyhow!("分表模式 '{}' 缺少闭合的 ']'", expr));
    };
    let close = open + 1 + rel_close;
    let prefix = &expr[..open];
    let inner = expr[open + 1..close].trim();
    let suffix = &expr[close + 1..];

    let Some((start_s, end_s)) = inner.split_once('-') else {
        // Not a range expression like [00-63]; treat literally so SQL identifiers containing brackets aren't corrupted
        return Ok(vec![expr.to_string()]);
    };
    let start_s = start_s.trim();
    let end_s = end_s.trim();
    let start: usize = start_s
        .parse()
        .map_err(|_| anyhow!("分表区间 '{}' 起点 '{}' 不是有效非负整数", expr, start_s))?;
    let end: usize = end_s
        .parse()
        .map_err(|_| anyhow!("分表区间 '{}' 终点 '{}' 不是有效非负整数", expr, end_s))?;
    if end < start {
        return Err(anyhow!("分表区间 '{}' 终点小于起点 ({} < {})", expr, end, start));
    }
    let count = end - start + 1;
    if count > max_items {
        return Err(anyhow!(
            "分表区间 '{}' 展开数 {} 超过上限 {}",
            expr,
            count,
            max_items
        ));
    }
    // Preserve leading-zero padding width when start has leading zero (e.g. "00" -> width 2).
    let pad_width = if start_s.len() > 1 && start_s.starts_with('0') {
        start_s.len()
    } else if end_s.len() > 1 && end_s.starts_with('0') {
        end_s.len()
    } else {
        0
    };

    // Recursively expand any additional `[a-b]` in suffix (e.g. `t_[0-1]_[00-03]`)
    let suffix_variants = expand_single_bracket_pattern(suffix, max_items)?;
    let mut out = Vec::with_capacity(count.saturating_mul(suffix_variants.len()));
    for n in start..=end {
        let num_str = if pad_width > 0 {
            format!("{:0width$}", n, width = pad_width)
        } else {
            n.to_string()
        };
        for suf in &suffix_variants {
            if out.len() >= max_items {
                return Err(anyhow!(
                    "分表模式 '{}' 展开后的表数量超过安全上限 ({})",
                    expr,
                    max_items
                ));
            }
            out.push(format!("{}{}{}", prefix, num_str, suf));
        }
    }
    Ok(out)
}

/// Expands `(db_pattern, table_pattern)` into `(db, table)` pairs while interleaving across
/// databases in round-robin order so parallel workers spread load evenly across source shards.
pub fn expand_db_table_patterns(
    db_pattern: &str,
    table_pattern: &str,
) -> Result<Vec<(String, String)>> {
    let dbs = if db_pattern.trim().is_empty() {
        vec![String::new()]
    } else {
        expand_table_pattern(db_pattern)?
    };
    let tables = expand_table_pattern(table_pattern)?;
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let mut pairs = Vec::with_capacity(dbs.len().saturating_mul(tables.len()));
    for db in &dbs {
        for tbl in &tables {
            // Support inline `db.table` inside comma-separated table list
            if let Some((inline_db, inline_tbl)) = tbl.split_once('.') {
                if !inline_db.is_empty() && !inline_tbl.is_empty() && dbs.len() == 1 {
                    pairs.push((inline_db.trim().to_string(), inline_tbl.trim().to_string()));
                    continue;
                }
            }
            pairs.push((db.clone(), tbl.clone()));
        }
    }
    Ok(round_robin_interleave_by_key(pairs, |(db, _)| db.clone()))
}

/// Interleaves items across distinct grouping keys in round-robin order (e.g. by source DB/host),
/// mirroring DataX's source-instance load balancing so concurrent workers never stampede one shard.
pub fn round_robin_interleave_by_key<T, K, F>(items: Vec<T>, key_fn: F) -> Vec<T>
where
    K: Eq + std::hash::Hash,
    F: Fn(&T) -> K,
{
    if items.len() <= 1 {
        return items;
    }
    let mut order: Vec<K> = Vec::new();
    let mut buckets: std::collections::HashMap<K, VecDeque<T>> = std::collections::HashMap::new();
    for item in items {
        let k = key_fn(&item);
        if let Some(q) = buckets.get_mut(&k) {
            q.push_back(item);
        } else {
            let mut q = VecDeque::new();
            q.push_back(item);
            buckets.insert(key_fn(q.front().unwrap()), q);
            order.push(k);
        }
    }
    let mut out = Vec::new();
    let mut remaining = true;
    while remaining {
        remaining = false;
        for k in &order {
            if let Some(q) = buckets.get_mut(k) {
                if let Some(item) = q.pop_front() {
                    out.push(item);
                    if !q.is_empty() {
                        remaining = true;
                    }
                }
            }
        }
    }
    out
}

/// Expands DataX-compatible `@table` placeholders in `pre_sql` / `post_sql` to `qualified_table`
/// while ignoring `@table` occurrences inside single/double string literals or longer identifiers
/// such as `@table_name`.
pub fn expand_table_placeholder(sql: &str, qualified_table: &str) -> String {
    if !sql.contains("@table") && !sql.contains("@TABLE") {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
        let ch = bytes[i];
        if in_single {
            out.push(ch as char);
            if ch == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            out.push(ch as char);
            if ch == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if ch == b'\'' {
            in_single = true;
            out.push('\'');
            i += 1;
            continue;
        }
        if ch == b'"' {
            in_double = true;
            out.push('"');
            i += 1;
            continue;
        }
        if ch == b'@' && i + 6 <= bytes.len() && sql[i..i + 6].eq_ignore_ascii_case("@table") {
            let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let next_ok = i + 6 == bytes.len()
                || !(bytes[i + 6].is_ascii_alphanumeric() || bytes[i + 6] == b'_');
            if prev_ok && next_ok {
                out.push_str(qualified_table);
                i += 6;
                continue;
            }
        }
        // Preserve multi-byte UTF-8 characters safely
        let s = &sql[i..];
        let c = s.chars().next().unwrap();
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// Validates `pre_sql` or `post_sql` statement syntax via `sqlparser` AST before offline sync runs.
/// Replaces `@table` placeholders with a safe dummy identifier during pre-flight parse so
/// `DELETE FROM @table WHERE dt = '20250101'` validates accurately.
pub fn validate_hook_sql_ast(sql: &str, engine: EngineType, label: &str) -> Result<usize> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Ok(0);
    }
    let normalized = expand_table_placeholder(trimmed, "__rcdc_target_table__");
    let stmts = match engine {
        EngineType::Mysql | EngineType::Oceanbase | EngineType::Doris => {
            Parser::parse_sql(&MySqlDialect {}, &normalized)
        }
        EngineType::Postgres | EngineType::Kingbase => {
            Parser::parse_sql(&PostgreSqlDialect {}, &normalized)
        }
        EngineType::Sqlserver => Parser::parse_sql(&MsSqlDialect {}, &normalized),
        _ => Parser::parse_sql(&GenericDialect {}, &normalized),
    }
    .map_err(|e| anyhow!("{} SQL 语法校验失败: {}", label, e))?;
    Ok(stmts.len())
}

/// Formats a qualified table identifier for `@table` placeholder binding according to target dialect.
pub fn format_qualified_table(engine: EngineType, db: &str, table: &str) -> String {
    let db_t = db.trim();
    let tbl_t = table.trim();
    match engine {
        EngineType::Postgres | EngineType::Kingbase | EngineType::Snowflake => {
            let q_tbl = format!("\"{}\"", tbl_t.replace('"', "\"\""));
            if db_t.is_empty() {
                q_tbl
            } else {
                format!("\"{}\".{}", db_t.replace('"', "\"\""), q_tbl)
            }
        }
        EngineType::Sqlserver => {
            let q_tbl = format!("[{}]", tbl_t.replace(']', "]]"));
            if db_t.is_empty() {
                q_tbl
            } else {
                format!("[{}].{}", db_t.replace(']', "]]"), q_tbl)
            }
        }
        _ => {
            let q_tbl = format!("`{}`", tbl_t.replace('`', "``"));
            if db_t.is_empty() {
                q_tbl
            } else {
                format!("`{}`.{}", db_t.replace('`', "``"), q_tbl)
            }
        }
    }
}

/// Checks numeric overflow when casting arbitrary string/number into `i64` (DataX `OverFlowUtil` equivalent).
pub fn checked_i64_from_str(raw: &str) -> Result<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() {
        return Ok(v);
    }
    if let Ok(v128) = s.parse::<i128>() {
        return i64::try_from(v128).map_err(|_| {
            anyhow!(
                "NUMERIC_OVERFLOW: 数值 '{}' 超出 64 位有符号整数范围 [{}..={}]",
                s,
                i64::MIN,
                i64::MAX
            )
        });
    }
    // Try decimal with zero fractional part (e.g. "42.00")
    if let Some((int_part, frac_part)) = s.split_once('.') {
        if !frac_part.is_empty() && frac_part.bytes().all(|b| b == b'0') {
            return checked_i64_from_str(int_part);
        }
    }
    Err(anyhow!("无法将 '{}' 转换为整数 (i64)", s))
}

/// Checks numeric overflow when casting string/decimal to finite `f64` (rejects `Infinity`/`NaN`).
pub fn checked_f64_from_str(raw: &str) -> Result<f64> {
    let s = raw.trim();
    let v: f64 = s
        .parse()
        .map_err(|_| anyhow!("无法将 '{}' 转换为浮点数 (f64)", s))?;
    if !v.is_finite() {
        return Err(anyhow!(
            "NUMERIC_OVERFLOW: 数值 '{}' 转换为浮点数溢出 (得到 {})",
            s,
            v
        ));
    }
    Ok(v)
}

/// Resolves an `encoding_rs::Encoding` by label (supports `utf-8`, `gbk`, `gb18030`, `gb2312`,
/// `big5`, `shift_jis`, `euc-kr`, `latin1`/`iso-8859-1`, `windows-1252`, etc.).
pub fn resolve_charset(name: &str) -> Result<&'static Encoding> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("utf-8") || trimmed.eq_ignore_ascii_case("utf8") {
        return Ok(encoding_rs::UTF_8);
    }
    if trimmed.eq_ignore_ascii_case("latin1") || trimmed.eq_ignore_ascii_case("iso-8859-1") {
        return Ok(encoding_rs::WINDOWS_1252);
    }
    Encoding::for_label(trimmed.as_bytes())
        .ok_or_else(|| anyhow!("不支持的字符编码 '{}'", trimmed))
}

/// Decodes raw bytes using the requested charset (`UTF-8`, `GBK`, `GB18030`, etc.).
/// Strips UTF-8 BOM when decoding UTF-8.
pub fn decode_bytes_with_encoding(bytes: &[u8], encoding_name: &str) -> Result<String> {
    let enc = resolve_charset(encoding_name)?;
    if enc == encoding_rs::UTF_8 {
        let stripped = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
        return std::str::from_utf8(stripped)
            .map(|s| s.to_string())
            .map_err(|e| anyhow!("UTF-8 解码失败: {}", e));
    }
    let (decoded, _actual, had_errors) = enc.decode(bytes);
    if had_errors {
        // Still produce replacement-safe decoded text? Fail-fast only if completely invalid?
        // DataX decodes with charset replacement while surfacing a warning; keep lossy-free check optional.
        return Ok(decoded.into_owned());
    }
    Ok(decoded.into_owned())
}

/// Encodes a UTF-8 string into bytes of the requested target charset (`UTF-8`, `GBK`, `GB18030`, etc.).
pub fn encode_str_with_encoding(text: &str, encoding_name: &str) -> Result<Vec<u8>> {
    let enc = resolve_charset(encoding_name)?;
    if enc == encoding_rs::UTF_8 {
        return Ok(text.as_bytes().to_vec());
    }
    let (encoded, _actual, _unmappable) = enc.encode(text);
    Ok(encoded.into_owned())
}

/// Re-decodes a string that was previously read as Latin1/ISO-8859-1 code points (`U+0000..=U+00FF`)
/// using `mandatory_encoding` (e.g. `GBK` / `GB18030` / `UTF-8`), rescuing legacy mis-configured databases.
pub fn rescue_latin1_string_with_encoding(raw: &str, mandatory_encoding: &str) -> Result<String> {
    let enc = resolve_charset(mandatory_encoding)?;
    // If every char fits in a single byte (typical when Latin1 column stores raw GBK/UTF8 bytes),
    // recover the original raw byte sequence; otherwise decode the UTF-8 bytes directly.
    let bytes: Vec<u8> = if raw.chars().all(|c| (c as u32) <= 0xFF) {
        raw.chars().map(|c| c as u8).collect()
    } else {
        raw.as_bytes().to_vec()
    };
    let (decoded, _, _) = enc.decode(&bytes);
    Ok(decoded.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_i128_ranges_without_overflow() {
        let splits = split_i128_range(i64::MAX as i128 - 10, i64::MAX as i128 + 10, 4);
        assert_eq!(splits.len(), 4);
        assert_eq!(splits[0].0, i64::MAX as i128 - 10);
        assert!(!splits[0].2);
        assert_eq!(splits[3].1, i64::MAX as i128 + 10);
        assert!(splits[3].2);
        for w in splits.windows(2) {
            assert_eq!(w[0].1, w[1].0);
        }
    }

    #[test]
    fn splits_ascii_strings_monotonically() {
        let splits = split_ascii_string_range(
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
            5,
        )
        .unwrap();
        assert_eq!(splits.len(), 5);
        assert_eq!(splits[0].0, "00000000-0000-0000-0000-000000000000");
        assert_eq!(splits.last().unwrap().1, "ffffffff-ffff-ffff-ffff-ffffffffffff");
        assert!(splits.last().unwrap().2);
        for w in splits.windows(2) {
            assert!(w[0].0 < w[0].1);
            assert_eq!(w[0].1, w[1].0);
        }
    }

    #[test]
    fn splits_timestamps_preserving_exact_final_precision() {
        let splits = split_timestamp_range(
            "2025-01-01 00:00:00.000000",
            "2025-01-01 01:00:00.987654",
            4,
        )
        .unwrap();
        assert_eq!(splits.len(), 4);
        assert_eq!(splits[0].0, "2025-01-01 00:00:00.000000");
        assert_eq!(splits.last().unwrap().1, "2025-01-01 01:00:00.987654");
        assert!(splits.last().unwrap().2);
        for w in splits.windows(2) {
            assert_eq!(w[0].1, w[1].0);
        }
    }

    #[test]
    fn expands_sharded_table_patterns_with_leading_zeros_and_interleaves() {
        let tbls = expand_table_pattern("orders_[00-03]").unwrap();
        assert_eq!(tbls, vec!["orders_00", "orders_01", "orders_02", "orders_03"]);

        let mixed = expand_table_pattern("t_a, t_[1-2]").unwrap();
        assert_eq!(mixed, vec!["t_a", "t_1", "t_2"]);

        let pairs = expand_db_table_patterns("db_[0-1]", "ord_[00-01]").unwrap();
        // Round-robin interleaved across db_0 and db_1
        assert_eq!(
            pairs,
            vec![
                ("db_0".to_string(), "ord_00".to_string()),
                ("db_1".to_string(), "ord_00".to_string()),
                ("db_0".to_string(), "ord_01".to_string()),
                ("db_1".to_string(), "ord_01".to_string()),
            ]
        );
    }

    #[test]
    fn expands_table_placeholder_safely_and_validates_hook_sql_ast() {
        let sql = "DELETE FROM @table WHERE note <> '@table' AND col = @table_extra; ANALYZE TABLE @table";
        let expanded = expand_table_placeholder(sql, "`dw`.`orders`");
        assert_eq!(
            expanded,
            "DELETE FROM `dw`.`orders` WHERE note <> '@table' AND col = @table_extra; ANALYZE TABLE `dw`.`orders`"
        );

        let count = validate_hook_sql_ast(
            "DELETE FROM @table WHERE dt = '20250101';",
            EngineType::Mysql,
            "pre_sql",
        )
        .unwrap();
        assert_eq!(count, 1);

        assert!(validate_hook_sql_ast(
            "DELET FORM bad_syntax;;;",
            EngineType::Mysql,
            "post_sql"
        )
        .is_err());
    }

    #[test]
    fn checks_numeric_overflow_and_gbk_charset_rescue() {
        assert_eq!(checked_i64_from_str("42").unwrap(), 42);
        assert_eq!(checked_i64_from_str("42.00").unwrap(), 42);
        assert!(checked_i64_from_str("999999999999999999999999").is_err());
        assert!(checked_f64_from_str("1e400").is_err());
        assert_eq!(checked_f64_from_str("3.14").unwrap(), 3.14);

        let gbk_bytes = encode_str_with_encoding("中文测试", "GBK").unwrap();
        assert_eq!(decode_bytes_with_encoding(&gbk_bytes, "GBK").unwrap(), "中文测试");
        let latin1_garbled: String = gbk_bytes.iter().map(|&b| b as char).collect();
        assert_eq!(
            rescue_latin1_string_with_encoding(&latin1_garbled, "GBK").unwrap(),
            "中文测试"
        );
    }
}
