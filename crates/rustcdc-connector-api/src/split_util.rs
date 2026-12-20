//! Shared pure-Rust offline splitting, table-pattern expansion, hook SQL AST validation,
//! numeric overflow protection, and character-encoding utilities inspired by Alibaba DataX.

use anyhow::{anyhow, Result};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeDelta};
use encoding_rs::Encoding;
use rustcdc_protocol::EngineType;
use sqlparser::dialect::{
    ClickHouseDialect, GenericDialect, MsSqlDialect, MySqlDialect, PostgreSqlDialect,
    SQLiteDialect, SnowflakeDialect,
};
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
    let (eff_chunks, base_step, rem) = if let Some(total) = span.checked_add(1) {
        let eff = (target as u128).min(total).max(1);
        (eff, total / eff, total % eff)
    } else {
        // span == u128::MAX => total == 2^128 == u128::MAX + 1, and target >= 2.
        let eff = target as u128;
        let q = u128::MAX / eff;
        let r = u128::MAX % eff;
        if r + 1 == eff {
            (eff, q + 1, 0)
        } else {
            (eff, q, r + 1)
        }
    };

    let mut out = Vec::with_capacity(eff_chunks as usize);
    let mut cur = min;
    for i in 0..eff_chunks {
        let width = base_step + if i < rem { 1 } else { 0 };
        let is_last = i + 1 == eff_chunks;
        if is_last {
            out.push((cur, max, true));
        } else {
            // Advance via unsigned two's-complement arithmetic so widths >= 2^127 never wrap negative.
            let next = (cur as u128).wrapping_add(width) as i128;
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
        let safe = d.clamp(0x20, 0x7e);
        bytes.push(safe);
    }
    String::from_utf8(bytes).unwrap_or_default()
}

struct ParsedTemporal {
    utc_dt: NaiveDateTime,
    is_date_only: bool,
    offset: Option<FixedOffset>,
}

/// Parses a SQL/ISO timestamp or date string into a `NaiveDateTime` (in UTC when an explicit
/// timezone offset is present), tracking whether it was date-only and preserving any offset
/// (RFC3339 or PostgreSQL short offsets such as `+00`, `+08`, `-05`).
fn parse_sql_temporal(raw: &str) -> Option<ParsedTemporal> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(ParsedTemporal {
            utc_dt: dt.naive_utc(),
            is_date_only: false,
            offset: Some(*dt.offset()),
        });
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%d %H:%M:%S%.f %#z",
        "%Y-%m-%d %H:%M:%S %#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
        "%Y-%m-%dT%H:%M:%S%#z",
        "%Y/%m/%d %H:%M:%S%.f%#z",
        "%Y/%m/%d %H:%M:%S%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Some(ParsedTemporal {
                utc_dt: dt.naive_utc(),
                is_date_only: false,
                offset: Some(*dt.offset()),
            });
        }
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
            return Some(ParsedTemporal {
                utc_dt: ndt,
                is_date_only: false,
                offset: None,
            });
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .or_else(|_| NaiveDate::parse_from_str(trimmed, "%Y/%m/%d"))
    {
        return d.and_hms_opt(0, 0, 0).map(|dt| ParsedTemporal {
            utc_dt: dt,
            is_date_only: true,
            offset: None,
        });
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
    let min_parsed = parse_sql_temporal(min_raw)
        .ok_or_else(|| anyhow!("无法解析切分下界时间 '{}'", min_raw))?;
    let max_parsed = parse_sql_temporal(max_raw)
        .ok_or_else(|| anyhow!("无法解析切分上界时间 '{}'", max_raw))?;
    let min_dt = min_parsed.utc_dt;
    let max_dt = max_parsed.utc_dt;
    let is_date_only = min_parsed.is_date_only && max_parsed.is_date_only;
    let tz_offset = min_parsed.offset.or(max_parsed.offset);

    let min_us = min_dt.and_utc().timestamp_micros();
    let max_us = max_dt.and_utc().timestamp_micros();
    if min_us >= max_us || target == 1 {
        return Ok(vec![(min_raw.to_string(), max_raw.to_string(), true)]);
    }

    let span_us = max_us.abs_diff(min_us) as u128;
    let step_us = (span_us / target as u128).max(if is_date_only { 86_400_000_000 } else { 1 });

    let mut boundaries: Vec<String> = Vec::with_capacity(target + 1);
    boundaries.push(min_raw.to_string());
    let mut cur_dt = min_dt;
    let mut prev_dt = min_dt;
    for _ in 1..target {
        let Some(next_dt) = cur_dt.checked_add_signed(TimeDelta::microseconds(step_us as i64))
        else {
            break;
        };
        if next_dt >= max_dt {
            break;
        }
        if next_dt > prev_dt && next_dt < max_dt {
            let formatted = if is_date_only {
                next_dt.format("%Y-%m-%d").to_string()
            } else if let Some(offset) = tz_offset {
                let zoned = next_dt.and_utc().with_timezone(&offset);
                if zoned.timestamp_subsec_micros() == 0 {
                    zoned.format("%Y-%m-%dT%H:%M:%S%:z").to_string()
                } else {
                    zoned.format("%Y-%m-%dT%H:%M:%S%.6f%:z").to_string()
                }
            } else if next_dt.and_utc().timestamp_subsec_micros() == 0 {
                next_dt.format("%Y-%m-%d %H:%M:%S").to_string()
            } else {
                next_dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
            };
            boundaries.push(formatted);
            prev_dt = next_dt;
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

const MAX_EXPANDED: usize = 4096;

/// Expands a DataX-style sharded table pattern such as:
/// - `"orders_[00-63]"` -> `["orders_00", "orders_01", ..., "orders_63"]` (preserves leading zeros)
/// - `"t1, t2, t_[0-2]"` -> `["t1", "t2", "t_0", "t_1", "t_2"]`
/// - `"orders"` -> `["orders"]`
///
/// Rejects malformed ranges or expansions exceeding `max_tables` (4096) to prevent OOM.
pub fn expand_table_pattern(pattern: &str) -> Result<Vec<String>> {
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
        let remaining = MAX_EXPANDED.saturating_sub(results.len());
        let expanded = expand_single_bracket_pattern(part, remaining)?;
        if results
            .len()
            .checked_add(expanded.len())
            .is_none_or(|n| n > MAX_EXPANDED)
        {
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

fn is_ascii_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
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

    let numeric_range = inner
        .split_once('-')
        .map(|(s, e)| (s.trim(), e.trim()))
        .filter(|(s, e)| is_ascii_digits(s) && is_ascii_digits(e));

    let Some((start_s, end_s)) = numeric_range else {
        // Not a numeric range expression like [00-63]; keep literal bracket segment
        // (e.g. SQL Server `[my_tbl]` or `[my-schema]`) and continue expanding `suffix`.
        let suffix_variants = expand_single_bracket_pattern(suffix, max_items)?;
        let literal_prefix = &expr[..=close];
        let mut out = Vec::with_capacity(suffix_variants.len());
        for suf in suffix_variants {
            out.push(format!("{}{}", literal_prefix, suf));
        }
        return Ok(out);
    };

    let start: usize = start_s
        .parse()
        .map_err(|_| anyhow!("分表区间 '{}' 起点 '{}' 不是有效非负整数", expr, start_s))?;
    let end: usize = end_s
        .parse()
        .map_err(|_| anyhow!("分表区间 '{}' 终点 '{}' 不是有效非负整数", expr, end_s))?;
    if end < start {
        return Err(anyhow!("分表区间 '{}' 终点小于起点 ({} < {})", expr, end, start));
    }
    let count = end
        .checked_sub(start)
        .and_then(|d| d.checked_add(1))
        .filter(|&c| c <= max_items)
        .ok_or_else(|| {
            anyhow!(
                "分表区间 '{}' 展开数超过上限 {}",
                expr,
                max_items
            )
        })?;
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
    let total = count
        .checked_mul(suffix_variants.len())
        .filter(|&n| n <= max_items)
        .ok_or_else(|| {
            anyhow!(
                "分表模式 '{}' 展开后的表数量超过安全上限 ({})",
                expr,
                max_items
            )
        })?;
    let mut out = Vec::with_capacity(total);
    for n in start..=end {
        let num_str = if pad_width > 0 {
            format!("{:0width$}", n, width = pad_width)
        } else {
            n.to_string()
        };
        for suf in &suffix_variants {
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
    let total_pairs = dbs
        .len()
        .checked_mul(tables.len())
        .filter(|&n| n <= MAX_EXPANDED)
        .ok_or_else(|| {
            anyhow!(
                "库表模式 ('{}', '{}') 展开后的数量超过安全上限 ({})",
                db_pattern,
                table_pattern,
                MAX_EXPANDED
            )
        })?;
    let mut pairs = Vec::with_capacity(total_pairs);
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
/// while ignoring `@table` occurrences inside SQL comments (`--`, `/* */`), single/double string
/// literals, or longer identifiers such as `@table_name`.
pub fn expand_table_placeholder(sql: &str, qualified_table: &str) -> String {
    expand_table_placeholder_inner(sql, qualified_table, true, false)
}

/// Dialect-aware variant of [`expand_table_placeholder`]: ANSI SQL engines (PostgreSQL, Kingbase,
/// SQL Server) treat `\` as a literal character inside standard `'...'` strings (with PostgreSQL
/// `E'...'` escape strings honored explicitly), preventing trailing backslashes like `'C:\'` from
/// breaking subsequent `@table` expansion.
pub fn expand_table_placeholder_for_engine(
    sql: &str,
    qualified_table: &str,
    engine: EngineType,
) -> String {
    match engine {
        EngineType::Postgres | EngineType::Kingbase => {
            expand_table_placeholder_inner(sql, qualified_table, false, true)
        }
        EngineType::Sqlserver | EngineType::Rustsql => {
            expand_table_placeholder_inner(sql, qualified_table, false, false)
        }
        _ => expand_table_placeholder_inner(sql, qualified_table, true, false),
    }
}

fn expand_table_placeholder_inner(
    sql: &str,
    qualified_table: &str,
    default_backslash_escapes: bool,
    allow_pg_escape_string: bool,
) -> String {
    let bytes = sql.as_bytes();
    if !bytes
        .windows(6)
        .any(|w| w.eq_ignore_ascii_case(b"@table"))
    {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + 32);
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_single_backslash = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    while i < bytes.len() {
        let ch = bytes[i];
        if in_line_comment {
            let c = sql[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
            if c == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_block_comment {
            if ch == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                out.push_str("*/");
                i += 2;
                in_block_comment = false;
                continue;
            }
            let c = sql[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        if in_single || in_double {
            let quote = if in_single { b'\'' } else { b'"' };
            let allow_bs = if in_single {
                in_single_backslash
            } else {
                default_backslash_escapes
            };
            if allow_bs && ch == b'\\' {
                out.push('\\');
                i += 1;
                if i < bytes.len() {
                    let c = sql[i..].chars().next().unwrap();
                    out.push(c);
                    i += c.len_utf8();
                }
                continue;
            }
            if ch == quote {
                out.push(quote as char);
                if i + 1 < bytes.len() && bytes[i + 1] == quote {
                    out.push(quote as char);
                    i += 2;
                    continue;
                }
                if in_single {
                    in_single = false;
                    in_single_backslash = false;
                } else {
                    in_double = false;
                }
                i += 1;
                continue;
            }
            let c = sql[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        if ch == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            out.push_str("--");
            i += 2;
            continue;
        }
        if ch == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            in_block_comment = true;
            out.push_str("/*");
            i += 2;
            continue;
        }
        if ch == b'\'' {
            let is_pg_e_prefix = allow_pg_escape_string
                && i > 0
                && matches!(bytes[i - 1], b'e' | b'E')
                && (i == 1
                    || !(bytes[i - 2].is_ascii_alphanumeric() || bytes[i - 2] == b'_'));
            in_single = true;
            in_single_backslash = default_backslash_escapes || is_pg_e_prefix;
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
        if ch == b'@'
            && i + 6 <= bytes.len()
            && bytes[i..i + 6].eq_ignore_ascii_case(b"@table")
        {
            let prev_ok =
                i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let next_ok = i + 6 == bytes.len()
                || !(bytes[i + 6].is_ascii_alphanumeric() || bytes[i + 6] == b'_');
            if prev_ok && next_ok {
                out.push_str(qualified_table);
                i += 6;
                continue;
            }
        }
        // Preserve multi-byte UTF-8 characters safely
        let c = sql[i..].chars().next().unwrap();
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
    let normalized = expand_table_placeholder_for_engine(trimmed, "__rcdc_target_table__", engine);
    let stmts = match engine {
        EngineType::Mysql | EngineType::Oceanbase | EngineType::Doris => {
            Parser::parse_sql(&MySqlDialect {}, &normalized)
        }
        EngineType::Postgres | EngineType::Kingbase => {
            Parser::parse_sql(&PostgreSqlDialect {}, &normalized)
        }
        EngineType::Sqlserver => Parser::parse_sql(&MsSqlDialect {}, &normalized),
        EngineType::Clickhouse => Parser::parse_sql(&ClickHouseDialect {}, &normalized),
        EngineType::Snowflake => Parser::parse_sql(&SnowflakeDialect {}, &normalized),
        EngineType::Rustsql => Parser::parse_sql(&SQLiteDialect {}, &normalized),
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
        EngineType::Rustsql => {
            // RustSQL selects database via session-level UseDb; SQLite rejects `"db"."table"` unless ATTACHed.
            format!("\"{}\"", tbl_t.replace('"', "\"\""))
        }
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

/// Re-decodes a string that was previously read as Latin1/ISO-8859-1 (`U+0000..=U+00FF`) or
/// Windows-1252 / MySQL `latin1` (including CP1252 `0x80..=0x9F` mappings) using
/// `mandatory_encoding` (e.g. `GBK` / `GB18030` / `UTF-8`), rescuing legacy mis-configured databases.
/// Strings that already contain genuine non-Latin1 Unicode (e.g. valid UTF-8 CJK) are returned unchanged.
pub fn rescue_latin1_string_with_encoding(raw: &str, mandatory_encoding: &str) -> Result<String> {
    let enc = resolve_charset(mandatory_encoding)?;
    let bytes: Vec<u8> = if raw.chars().all(|c| (c as u32) <= 0xFF) {
        raw.chars().map(|c| c as u8).collect()
    } else {
        let (encoded, _, had_unmappable) = encoding_rs::WINDOWS_1252.encode(raw);
        if had_unmappable {
            return Ok(raw.to_string());
        }
        encoded.into_owned()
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
        assert_eq!(checked_f64_from_str("12.34").unwrap(), 12.34);

        let gbk_bytes = encode_str_with_encoding("中文测试", "GBK").unwrap();
        assert_eq!(decode_bytes_with_encoding(&gbk_bytes, "GBK").unwrap(), "中文测试");
        let latin1_garbled: String = gbk_bytes.iter().map(|&b| b as char).collect();
        assert_eq!(
            rescue_latin1_string_with_encoding(&latin1_garbled, "GBK").unwrap(),
            "中文测试"
        );
    }

    #[test]
    fn proto_01_expand_table_placeholder_handles_case_utf8_and_escapes() {
        // Mixed-case @Table without lowercase/uppercase @table must still expand
        assert_eq!(
            expand_table_placeholder("DELETE FROM @Table WHERE id > 0", "`db`.`t`"),
            "DELETE FROM `db`.`t` WHERE id > 0"
        );
        assert_eq!(
            expand_table_placeholder("SELECT * FROM @tAbLe", "\"public\".\"t\""),
            "SELECT * FROM \"public\".\"t\""
        );

        // Multi-byte UTF-8 inside single and double quotes must not turn into Latin-1 mojibake
        let utf8_sql =
            "DELETE FROM @Table WHERE note = '中文测试 @table' AND \"中文列 @Table\" = 1";
        assert_eq!(
            expand_table_placeholder(utf8_sql, "`dw`.`orders`"),
            "DELETE FROM `dw`.`orders` WHERE note = '中文测试 @table' AND \"中文列 @Table\" = 1"
        );

        // Backslash escapes (\' / \") and doubled quote escapes ('' / "") must not prematurely close literals
        let escaped_sql = r#"SELECT * FROM @table WHERE a = 'it\'s @table' AND b = 'x'' @table' AND c = "col ""@table""" AND d = "col \"@table\"" AND e = 'trail\\' AND f = @Table"#;
        assert_eq!(
            expand_table_placeholder(escaped_sql, "`dw`.`t`"),
            r#"SELECT * FROM `dw`.`t` WHERE a = 'it\'s @table' AND b = 'x'' @table' AND c = "col ""@table""" AND d = "col \"@table\"" AND e = 'trail\\' AND f = `dw`.`t`"#
        );

        // '@' followed by multi-byte UTF-8 must not panic on char boundary slicing
        let utf8_at_sql = "SELECT '@中文', @中文 FROM @Table WHERE name <> @table_name";
        assert_eq!(
            expand_table_placeholder(utf8_at_sql, "`dw`.`t`"),
            "SELECT '@中文', @中文 FROM `dw`.`t` WHERE name <> @table_name"
        );

        // Trailing backslash inside unclosed literal must not panic
        assert_eq!(
            expand_table_placeholder("SELECT * FROM @Table WHERE x = 'abc\\", "`t`"),
            "SELECT * FROM `t` WHERE x = 'abc\\"
        );

        // SQL line/block comments with apostrophes or @table must not corrupt expansion
        let commented = "-- don't expand @table here\n/* also @table 'quote */\nDELETE FROM @table WHERE id > 0";
        assert_eq!(
            expand_table_placeholder_for_engine(commented, "\"public\".\"t\"", EngineType::Postgres),
            "-- don't expand @table here\n/* also @table 'quote */\nDELETE FROM \"public\".\"t\" WHERE id > 0"
        );

        // ANSI SQL engines (PG/MSSQL): trailing backslash in standard `'C:\'` ends literal instead of escaping quote
        let ansi_sql = r#"SELECT 'C:\' AS p; DELETE FROM @table WHERE dir = 'D:\'"#;
        assert_eq!(
            expand_table_placeholder_for_engine(ansi_sql, "[dbo].[t]", EngineType::Sqlserver),
            r#"SELECT 'C:\' AS p; DELETE FROM [dbo].[t] WHERE dir = 'D:\'"#
        );
        // PostgreSQL E'...' escape string still respects \'
        let pg_e_sql = r#"SELECT E'it\'s @table' FROM @table"#;
        assert_eq!(
            expand_table_placeholder_for_engine(pg_e_sql, "\"public\".\"t\"", EngineType::Postgres),
            r#"SELECT E'it\'s @table' FROM "public"."t""#
        );

        // ClickHouse & Snowflake dialects validate dialect-specific hook SQL cleanly
        assert_eq!(
            validate_hook_sql_ast(
                "OPTIMIZE TABLE @table FINAL;",
                EngineType::Clickhouse,
                "post_sql"
            )
            .unwrap(),
            1
        );
        assert_eq!(
            validate_hook_sql_ast(
                "DELETE FROM @table WHERE meta:env::VARCHAR = 'prod';",
                EngineType::Snowflake,
                "pre_sql"
            )
            .unwrap(),
            1
        );
    }

    #[test]
    fn proto_02_split_i128_range_handles_full_domain_and_large_widths() {
        // Full i128::MIN..=i128::MAX (span == u128::MAX) with even chunks (width == 2^127)
        let splits2 = split_i128_range(i128::MIN, i128::MAX, 2);
        assert_eq!(splits2.len(), 2);
        assert_eq!(splits2[0], (i128::MIN, 0, false));
        assert_eq!(splits2[1], (0, i128::MAX, true));

        // Full i128::MIN..=i128::MAX with odd chunks (rem > 0)
        let splits3 = split_i128_range(i128::MIN, i128::MAX, 3);
        assert_eq!(splits3.len(), 3);
        assert_eq!(splits3[0].0, i128::MIN);
        assert_eq!(splits3[2].1, i128::MAX);
        assert!(!splits3[0].2 && !splits3[1].2 && splits3[2].2);
        for w in splits3.windows(2) {
            assert!(w[0].0 < w[0].1);
            assert_eq!(w[0].1, w[1].0);
        }
        // Verify chunk widths sum to 2^128: (q+1, q, q) where q = u128::MAX / 3
        let q = u128::MAX / 3;
        assert_eq!(splits3[0].0.abs_diff(splits3[0].1), q + 1);
        assert_eq!(splits3[1].0.abs_diff(splits3[1].1), q);
        assert_eq!(splits3[2].0.abs_diff(splits3[2].1) + 1, q);

        // span == u128::MAX - 1 with chunks == 2 still has first width == 2^127 (>= i128::MAX + 1)
        let splits_near_full = split_i128_range(i128::MIN, i128::MAX - 1, 2);
        assert_eq!(splits_near_full.len(), 2);
        assert_eq!(splits_near_full[0], (i128::MIN, 0, false));
        assert_eq!(splits_near_full[1], (0, i128::MAX - 1, true));
    }

    #[test]
    fn proto_03_split_timestamp_range_preserves_tz_and_non_space_formats() {
        // RFC3339 with non-UTC timezone offset preserves offset on intermediate bounds
        let tz_splits = split_timestamp_range(
            "2025-01-01T08:00:00+08:00",
            "2025-01-01T12:00:00+08:00",
            4,
        )
        .unwrap();
        assert_eq!(tz_splits.len(), 4);
        assert_eq!(tz_splits[0], ("2025-01-01T08:00:00+08:00".into(), "2025-01-01T09:00:00+08:00".into(), false));
        assert_eq!(tz_splits[1], ("2025-01-01T09:00:00+08:00".into(), "2025-01-01T10:00:00+08:00".into(), false));
        assert_eq!(tz_splits[2], ("2025-01-01T10:00:00+08:00".into(), "2025-01-01T11:00:00+08:00".into(), false));
        assert_eq!(tz_splits[3], ("2025-01-01T11:00:00+08:00".into(), "2025-01-01T12:00:00+08:00".into(), true));

        // PostgreSQL short offsets (+00, +08, -05) preserve offset and sub-second micros
        let pg_splits = split_timestamp_range(
            "2025-01-01 00:00:00+08",
            "2025-01-01 04:00:00.500000+08",
            4,
        )
        .unwrap();
        assert_eq!(pg_splits.len(), 4);
        assert_eq!(pg_splits[0].1, "2025-01-01T01:00:00.125000+08:00");
        assert_eq!(pg_splits[1].1, "2025-01-01T02:00:00.250000+08:00");
        assert_eq!(pg_splits[2].1, "2025-01-01T03:00:00.375000+08:00");
        assert_eq!(pg_splits[3].1, "2025-01-01 04:00:00.500000+08");

        let pg_neg = split_timestamp_range(
            "2025-01-01 00:00:00-05",
            "2025-01-01 02:00:00-05",
            2,
        )
        .unwrap();
        assert_eq!(pg_neg.len(), 2);
        assert_eq!(pg_neg[0].1, "2025-01-01T01:00:00-05:00");

        let pg_utc = split_timestamp_range(
            "2025-01-01 00:00:00+00",
            "2025-01-01 02:00:00+00",
            2,
        )
        .unwrap();
        assert_eq!(pg_utc.len(), 2);
        assert_eq!(pg_utc[0].1, "2025-01-01T01:00:00+00:00");

        // Naive 'T'-separated and '/'-separated timestamps must not collapse to 1 split
        let t_splits = split_timestamp_range(
            "2025-01-01T00:00:00",
            "2025-01-01T04:00:00",
            4,
        )
        .unwrap();
        assert_eq!(t_splits.len(), 4);
        assert_eq!(t_splits[0].1, "2025-01-01 01:00:00");
        assert_eq!(t_splits[3].1, "2025-01-01T04:00:00");

        let slash_splits = split_timestamp_range(
            "2025/01/01 00:00:00",
            "2025/01/01 04:00:00",
            4,
        )
        .unwrap();
        assert_eq!(slash_splits.len(), 4);
        assert_eq!(slash_splits[0].1, "2025-01-01 01:00:00");
        assert_eq!(slash_splits[3].1, "2025/01/01 04:00:00");

        let slash_dates = split_timestamp_range("2025/01/01", "2025/01/05", 4).unwrap();
        assert_eq!(slash_dates.len(), 4);
        assert_eq!(slash_dates[0].1, "2025-01-02");
        assert_eq!(slash_dates[3].1, "2025/01/05");

        // Wide year span exceeding i64::MAX microseconds (~292k years) must not overflow subtraction
        let wide_splits = split_timestamp_range(
            "-150000-01-01 00:00:00",
            "+150000-01-01 00:00:00",
            4,
        )
        .unwrap();
        assert_eq!(wide_splits.len(), 4);
        assert_eq!(wide_splits[0].0, "-150000-01-01 00:00:00");
        assert_eq!(wide_splits[3].1, "+150000-01-01 00:00:00");
        assert!(wide_splits[3].2);
    }

    #[test]
    fn proto_20_expand_table_pattern_overflow_dos_and_literal_brackets() {
        // u64::MAX range must return Err instead of panicking on end - start + 1
        assert!(expand_table_pattern("orders_[0-18446744073709551615]").is_err());

        // Nested multiplication exceeding MAX_EXPANDED must fail fast without DoS allocation
        assert!(expand_table_pattern("t_[0-4095]_[0-4095]").is_err());
        assert!(expand_table_pattern("t_[0-64]_[0-64]").is_err());

        // Cartesian product in expand_db_table_patterns must also be capped at MAX_EXPANDED (4096)
        assert!(expand_db_table_patterns("db_[0-99]", "t_[0-99]").is_err());
        assert_eq!(
            expand_db_table_patterns("db_[0-63]", "t_[0-63]").unwrap().len(),
            4096
        );
        assert!(expand_db_table_patterns("db_[0-63]", "t_[0-64]").is_err());

        // Non-numeric literal brackets keep the bracket segment and still expand suffix ranges
        assert_eq!(
            expand_table_pattern("[my_tbl]_[0-3]").unwrap(),
            vec!["[my_tbl]_0", "[my_tbl]_1", "[my_tbl]_2", "[my_tbl]_3"]
        );
        assert_eq!(
            expand_table_pattern("[my-schema]").unwrap(),
            vec!["[my-schema]"]
        );
        assert_eq!(
            expand_table_pattern("[my-schema].orders_[0-1]").unwrap(),
            vec!["[my-schema].orders_0", "[my-schema].orders_1"]
        );
        assert_eq!(
            expand_table_pattern("[prod-2025]_[00-01]").unwrap(),
            vec!["[prod-2025]_00", "[prod-2025]_01"]
        );

        // Reversed numeric range still rejected
        assert!(expand_table_pattern("orders_[5-1]").is_err());
    }

    #[test]
    fn proto_21_rescue_latin1_handles_cp1252_and_preserves_valid_unicode() {
        // MySQL latin1 (CP1252) mojibake containing 0x80..=0x9F bytes (e.g. UTF-8 "测试" -> 0x8B='‹', 0x95='•')
        let utf8_bytes = "测试€".as_bytes();
        let (cp1252_garbled, _, _) = encoding_rs::WINDOWS_1252.decode(utf8_bytes);
        assert!(!cp1252_garbled.chars().all(|c| (c as u32) <= 0xFF));
        assert_eq!(
            rescue_latin1_string_with_encoding(&cp1252_garbled, "UTF-8").unwrap(),
            "测试€"
        );

        // UTF-8 with both CP1252-mapped (0x80 -> U+20AC) and C1 pass-through (0x81 -> U+0081) bytes
        let mixed_utf8_bytes = "一丁测试€".as_bytes();
        let (cp1252_mixed_garbled, _, _) = encoding_rs::WINDOWS_1252.decode(mixed_utf8_bytes);
        assert!(!cp1252_mixed_garbled.chars().all(|c| (c as u32) <= 0xFF));
        assert_eq!(
            rescue_latin1_string_with_encoding(&cp1252_mixed_garbled, "UTF-8").unwrap(),
            "一丁测试€"
        );

        // GBK bytes falling into CP1252 0x80..=0x9F (0x82 -> U+201A '‚', 0x87 -> U+2021 '‡')
        let gbk_bytes = [0x82, 0x40, 0x87, 0x40, 0xD6, 0xD0, 0xCE, 0xC4];
        let expected_gbk_text = decode_bytes_with_encoding(&gbk_bytes, "GBK").unwrap();
        assert!(!expected_gbk_text.contains('\u{FFFD}'));
        let (cp1252_gbk_garbled, _, _) = encoding_rs::WINDOWS_1252.decode(&gbk_bytes);
        assert!(!cp1252_gbk_garbled.chars().all(|c| (c as u32) <= 0xFF));
        assert_eq!(
            rescue_latin1_string_with_encoding(&cp1252_gbk_garbled, "GBK").unwrap(),
            expected_gbk_text
        );

        // Already-valid UTF-8 CJK text must be returned unchanged rather than corrupted as GBK
        assert_eq!(
            rescue_latin1_string_with_encoding("中文测试", "GBK").unwrap(),
            "中文测试"
        );
        assert_eq!(
            rescue_latin1_string_with_encoding("Hello 中文 🚀", "GB18030").unwrap(),
            "Hello 中文 🚀"
        );
    }

    #[test]
    fn format_qualified_table_omits_db_prefix_for_rustsql() {
        // RustSQL selects database via session-level UseDb; SQLite rejects `"db"."table"`
        assert_eq!(
            format_qualified_table(EngineType::Rustsql, "analytics", "orders"),
            "\"orders\""
        );
        assert_eq!(
            format_qualified_table(EngineType::Postgres, "public", "orders"),
            "\"public\".\"orders\""
        );
    }
}
