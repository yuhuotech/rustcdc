use super::*;

/// Renders WeData-compatible date & custom schedule parameter macros such as:
/// `${yyyyMMdd}`, `${yyyy-MM-dd}`, `${yyyyMMdd-1d}`, `${yyyy-MM-dd-7d}`, `${bizdate}`, `${HH}`, `${HHmmss}`, `${custom_key}`.
pub fn render_schedule_macros(
    input: &str,
    biz_date: &str,
    custom_params: &BTreeMap<String, String>,
) -> String {
    render_schedule_macros_at(input, biz_date, None, custom_params)
}

/// Renders schedule macros anchored to an exact `scheduled_for` timestamp when provided
/// so hourly/minute backfills never collapse to wall-clock time.
pub fn render_schedule_macros_at(
    input: &str,
    biz_date: &str,
    scheduled_for: Option<&str>,
    custom_params: &BTreeMap<String, String>,
) -> String {
    render_schedule_macros_at_tz(input, biz_date, scheduled_for, custom_params, "Asia/Shanghai")
}

/// Timezone-aware variant of `render_schedule_macros_at`.
pub fn render_schedule_macros_at_tz(
    input: &str,
    biz_date: &str,
    scheduled_for: Option<&str>,
    custom_params: &BTreeMap<String, String>,
    timezone: &str,
) -> String {
    let base_dt = parse_schedule_anchor_tz(biz_date, scheduled_for, parse_tz(timezone));
    let mut out = input.to_string();

    // First expand user-defined custom schedule params (which themselves may reference date macros)
    for (k, v) in custom_params {
        let rendered_val =
            expand_builtin_date_macros_at(v.trim_matches('"').trim_matches('\''), base_dt);
        out = out.replace(&format!("${{{}}}", k), &rendered_val);
    }

    expand_builtin_date_macros_at(&out, base_dt)
}

fn parse_schedule_anchor_tz(
    biz_date: &str,
    scheduled_for: Option<&str>,
    tz: chrono_tz::Tz,
) -> DateTime<chrono_tz::Tz> {
    let parsed_biz_date = {
        let trimmed = biz_date.trim();
        if trimmed.is_empty() {
            None
        } else {
            NaiveDate::parse_from_str(trimmed, "%Y%m%d")
                .or_else(|_| NaiveDate::parse_from_str(trimmed, "%Y-%m-%d"))
                .ok()
        }
    };

    let parsed_sched_dt = scheduled_for
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|raw| {
            if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
                return Some(dt.with_timezone(&tz));
            }
            for fmt in [
                "%Y-%m-%dT%H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%d %H:%M:%S",
                "%Y%m%d%H%M%S",
            ] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, fmt) {
                    if let Some(dt) = tz.from_local_datetime(&ndt).earliest() {
                        return Some(dt);
                    }
                }
            }
            None
        });

    if let Some(sched_dt) = parsed_sched_dt {
        // Honor explicit biz_date override (e.g. manual run-now / DAG biz_date_override)
        // when its calendar date differs from scheduled_for, while preserving scheduled_for's time-of-day.
        if let Some(bdate) = parsed_biz_date {
            if bdate != sched_dt.date_naive() {
                let ndt = bdate.and_time(sched_dt.time());
                return tz.from_local_datetime(&ndt).earliest().unwrap_or(sched_dt);
            }
        }
        return sched_dt;
    }

    let now_tz = Utc::now().with_timezone(&tz);
    let base_date = parsed_biz_date.unwrap_or_else(|| now_tz.date_naive());
    let ndt = base_date.and_time(now_tz.time());
    tz.from_local_datetime(&ndt).earliest().unwrap_or(now_tz)
}

fn expand_builtin_date_macros_at(input: &str, base_dt: DateTime<chrono_tz::Tz>) -> String {
    if !input.contains("${") {
        return input.to_string();
    }
    static RE_DATE_MACROS: OnceLock<Regex> = OnceLock::new();
    let re = RE_DATE_MACROS.get_or_init(|| {
        Regex::new(
            r"\$\{(yyyy-MM-dd HH:mm:ss|yyyy-MM-dd HH|yyyy-MM-dd|yyyyMMddHHmmss|yyyyMMddHH|yyyyMMdd|bizdate|HHmmss|HH|mm|ss)([+-]\d+[dhms])?\}",
        )
        .expect("valid date macro regex")
    });
    re.replace_all(input, |caps: &regex::Captures| {
        let fmt_key = &caps[1];
        let delta = caps
            .get(2)
            .and_then(|m| {
                let s = m.as_str();
                let unit = s.chars().last()?;
                let num: i64 = s[..s.len() - 1].parse().ok()?;
                match unit {
                    'd' => Some(ChronoDuration::days(num.clamp(-365_000, 365_000))),
                    'h' => Some(ChronoDuration::hours(num.clamp(-8_760_000, 8_760_000))),
                    'm' => Some(ChronoDuration::minutes(num.clamp(-525_600_000, 525_600_000))),
                    's' => Some(ChronoDuration::seconds(num.clamp(-31_536_000_000, 31_536_000_000))),
                    _ => None,
                }
            })
            .unwrap_or_else(ChronoDuration::zero);
        let dt = base_dt + delta;
        match fmt_key {
            "yyyy-MM-dd HH:mm:ss" => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
            "yyyy-MM-dd HH" => dt.format("%Y-%m-%d %H").to_string(),
            "yyyy-MM-dd" => dt.format("%Y-%m-%d").to_string(),
            "yyyyMMddHHmmss" => dt.format("%Y%m%d%H%M%S").to_string(),
            "yyyyMMddHH" => dt.format("%Y%m%d%H").to_string(),
            "yyyyMMdd" | "bizdate" => dt.format("%Y%m%d").to_string(),
            "HHmmss" => dt.format("%H%M%S").to_string(),
            "HH" => dt.format("%H").to_string(),
            "mm" => dt.format("%M").to_string(),
            "ss" => dt.format("%S").to_string(),
            _ => caps[0].to_string(),
        }
    })
    .into_owned()
}

/// Applies field mapping (rename, reorder, constant expressions, transforms) for offline or single-table sync.
pub fn apply_field_mappings(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    schedule_params: &BTreeMap<String, String>,
) -> Result<RowRecord> {
    apply_field_mappings_with_options_at(row, mappings, biz_date, None, schedule_params, false)
}

pub fn apply_field_mappings_at(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    scheduled_for: Option<&str>,
    schedule_params: &BTreeMap<String, String>,
) -> Result<RowRecord> {
    apply_field_mappings_with_options_at_tz(
        row,
        mappings,
        biz_date,
        scheduled_for,
        schedule_params,
        false,
        "Asia/Shanghai",
    )
}

pub fn apply_field_mappings_at_tz(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    scheduled_for: Option<&str>,
    schedule_params: &BTreeMap<String, String>,
    timezone: &str,
) -> Result<RowRecord> {
    apply_field_mappings_with_options_at_tz(
        row,
        mappings,
        biz_date,
        scheduled_for,
        schedule_params,
        false,
        timezone,
    )
}

/// Applies explicit field mappings with optional preservation of absent source columns.
/// When `skip_absent_source_cols` is true (e.g. `binlog_row_image=MINIMAL` incremental UPDATEs),
/// mappings referencing columns absent from the sparse row image are omitted instead of
/// fabricating `CellValue::Null` and silently wiping untouched target columns.
pub fn apply_field_mappings_with_options(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    schedule_params: &BTreeMap<String, String>,
    skip_absent_source_cols: bool,
) -> Result<RowRecord> {
    apply_field_mappings_with_options_at(
        row,
        mappings,
        biz_date,
        None,
        schedule_params,
        skip_absent_source_cols,
    )
}

pub fn apply_field_mappings_with_options_at(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    scheduled_for: Option<&str>,
    schedule_params: &BTreeMap<String, String>,
    skip_absent_source_cols: bool,
) -> Result<RowRecord> {
    apply_field_mappings_with_options_at_tz(
        row,
        mappings,
        biz_date,
        scheduled_for,
        schedule_params,
        skip_absent_source_cols,
        "Asia/Shanghai",
    )
}

fn cached_json_path(raw: &str) -> Result<JsonPath> {
    static CACHE: OnceLock<RwLock<HashMap<String, JsonPath>>> = OnceLock::new();
    let key = raw.trim();
    let lock = CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = lock.read() {
        if let Some(jp) = guard.get(key) {
            return Ok(jp.clone());
        }
    }
    let parsed = JsonPath::parse(key)?;
    if let Ok(mut guard) = lock.write() {
        if guard.len() >= 1024 {
            guard.clear();
        }
        guard.insert(key.to_string(), parsed.clone());
    }
    Ok(parsed)
}

/// Validates all JSONPath `source_column` expressions in `mappings` upfront (Fail-Fast at startup).
pub fn validate_field_mapping_paths(mappings: &[FieldMappingItem]) -> Result<()> {
    for m in mappings {
        if let Some(sc) = m
            .source_column
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if sc.starts_with('$') {
                cached_json_path(sc).map_err(|e| {
                    anyhow!(
                        "FATAL_POLICY_ERROR: 字段映射目标列 `{}` 的源路径 '{}' 非法: {}",
                        m.target_column,
                        sc,
                        e
                    )
                })?;
            }
        }
    }
    Ok(())
}

pub fn apply_field_mappings_with_options_at_tz(
    row: &RowRecord,
    mappings: &[FieldMappingItem],
    biz_date: &str,
    scheduled_for: Option<&str>,
    schedule_params: &BTreeMap<String, String>,
    skip_absent_source_cols: bool,
    timezone: &str,
) -> Result<RowRecord> {
    if mappings.is_empty() {
        return Ok(row.clone());
    }
    // Build O(1) case-insensitive index for wide tables to avoid O(M * N) per-row scanning.
    let col_index: Option<HashMap<String, usize>> = if row.columns.len() > 8 && mappings.len() > 4 {
        Some(
            row.columns
                .iter()
                .enumerate()
                .map(|(i, c)| (c.to_ascii_lowercase(), i))
                .collect(),
        )
    } else {
        None
    };

    let mut cols = Vec::with_capacity(mappings.len());
    let mut vals = Vec::with_capacity(mappings.len());

    for m in mappings {
        let mut cell = if let Some(src_col) = m
            .source_column
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if src_col.starts_with('$') {
                let jp = cached_json_path(src_col).map_err(|e| {
                    anyhow!(
                        "字段映射目标列 `{}` 的 JSONPath '{}' 非法: {}",
                        m.target_column,
                        src_col,
                        e
                    )
                })?;
                match jp.extract_from_row(row) {
                    Some(v) => v,
                    None if skip_absent_source_cols => continue,
                    None => CellValue::Null,
                }
            } else {
                let direct = if let Some(idx_map) = &col_index {
                    idx_map
                        .get(&src_col.to_ascii_lowercase())
                        .and_then(|&i| row.values.get(i))
                        .cloned()
                } else {
                    row.get(src_col).cloned()
                };
                let found = direct.or_else(|| {
                    if src_col.contains('.') || src_col.contains('[') {
                        row.get_path(src_col)
                    } else {
                        None
                    }
                });
                match found {
                    Some(v) => v,
                    None if skip_absent_source_cols => continue,
                    None => CellValue::Null,
                }
            }
        } else if let Some(expr) = m.constant_expr.as_deref() {
            if let Some(tpl) = expr.trim().strip_prefix("template:") {
                CellValue::String(render_row_template(tpl, row))
            } else {
                eval_constant_expr_tz(expr, biz_date, scheduled_for, schedule_params, timezone)
            }
        } else {
            CellValue::Null
        };

        if let Some(tf) = m
            .transform
            .as_deref()
            .map(str::trim_start)
            .filter(|s| !s.trim().is_empty())
        {
            for step in split_transform_pipeline(tf) {
                if !step.is_empty() {
                    if let Some(tpl) = step.strip_prefix("template:") {
                        cell = CellValue::String(render_row_template(tpl, row));
                    } else {
                        cell = apply_single_transform_tz(cell, &step, timezone)?;
                    }
                }
            }
        }
        cols.push(m.target_column.clone());
        vals.push(cell);
    }

    Ok(RowRecord {
        columns: cols,
        values: vals,
    })
}

fn eval_constant_expr_tz(
    expr: &str,
    biz_date: &str,
    scheduled_for: Option<&str>,
    schedule_params: &BTreeMap<String, String>,
    timezone: &str,
) -> CellValue {
    let trimmed = expr.trim();
    if trimmed.eq_ignore_ascii_case("NOW()") || trimmed.eq_ignore_ascii_case("CURRENT_TIMESTAMP") {
        let now_str = Utc::now()
            .with_timezone(&parse_tz(timezone))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        return CellValue::String(now_str);
    }
    if trimmed.eq_ignore_ascii_case("UUID()") {
        return CellValue::String(uuid::Uuid::new_v4().to_string());
    }
    if trimmed.eq_ignore_ascii_case("NULL") {
        return CellValue::Null;
    }
    let rendered = render_schedule_macros_at_tz(
        trimmed.trim_matches('\'').trim_matches('"'),
        biz_date,
        scheduled_for,
        schedule_params,
        timezone,
    );
    CellValue::String(rendered)
}

/// Zero-dependency pure-Rust RFC 1321 MD5 hex digest for field masking / hashing transforms.
fn md5_hex(input: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
        5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
        4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
        6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    ];
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let (mut a0, mut b0, mut c0, mut d0) = (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([chunk[i * 4], chunk[i * 4 + 1], chunk[i * 4 + 2], chunk[i * 4 + 3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut digest = [0u8; 16];
    digest[0..4].copy_from_slice(&a0.to_le_bytes());
    digest[4..8].copy_from_slice(&b0.to_le_bytes());
    digest[8..12].copy_from_slice(&c0.to_le_bytes());
    digest[12..16].copy_from_slice(&d0.to_le_bytes());
    hex::encode(digest)
}

fn sha256_hex(input: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(input))
}

fn mask_phone_str(raw: &str) -> String {
    let chars: Vec<char> = raw.trim().chars().collect();
    if chars.len() >= 7 {
        let prefix: String = chars[..3].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        let stars = "*".repeat(chars.len() - 7);
        format!("{}{}{}", prefix, stars, suffix)
    } else if chars.len() > 2 {
        format!("{}{}{}", chars[0], "*".repeat(chars.len() - 2), chars[chars.len() - 1])
    } else {
        raw.to_string()
    }
}

fn mask_idcard_str(raw: &str) -> String {
    let chars: Vec<char> = raw.trim().chars().collect();
    if chars.len() >= 10 {
        let prefix: String = chars[..6].iter().collect();
        let suffix: String = chars[chars.len() - 4..].iter().collect();
        format!("{}{}{}", prefix, "*".repeat(chars.len() - 10), suffix)
    } else {
        mask_phone_str(raw)
    }
}

fn json_extract_path(raw: &str, path: &str) -> CellValue {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
        return CellValue::Null;
    };
    let trimmed_orig = path.trim();
    if JsonPath::is_json_path(trimmed_orig) {
        if let Ok(jp) = cached_json_path(trimmed_orig) {
            return match jp.extract_from_json(&val) {
                Some(found) => CellValue::from_json_value(found),
                None => CellValue::Null,
            };
        }
    }
    let trimmed = trimmed_orig.trim_start_matches('$').trim_start_matches('.');
    if trimmed.is_empty() {
        return CellValue::String(val.to_string());
    }
    let mut cur = &val;
    for part in trimmed.split('.') {
        if part.is_empty() {
            continue;
        }
        if let Some(next) = cur.get(part) {
            cur = next;
        } else if let Ok(idx) = part.parse::<usize>() {
            if let Some(next) = cur.get(idx) {
                cur = next;
            } else {
                return CellValue::Null;
            }
        } else {
            return CellValue::Null;
        }
    }
    match cur {
        serde_json::Value::Null => CellValue::Null,
        serde_json::Value::Bool(b) => CellValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CellValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                CellValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                CellValue::Float(f)
            } else {
                CellValue::String(n.to_string())
            }
        }
        serde_json::Value::String(s) => CellValue::String(s.clone()),
        other => CellValue::String(other.to_string()),
    }
}

fn finalize_transform_stage(raw: &str) -> Option<String> {
    let lead_trimmed = raw.trim_start();
    if lead_trimmed.trim().is_empty() {
        return None;
    }
    let lower = lead_trimmed.to_ascii_lowercase();
    if lower.starts_with("prepend:")
        || lower.starts_with("append:")
        || lower.starts_with("template:")
        || lower.starts_with("pad_left:")
        || lower.starts_with("pad_right:")
        || lower.starts_with("dx_pad:")
        || lower.starts_with("replace_range:")
        || lower.starts_with("dx_replace:")
    {
        Some(lead_trimmed.to_string())
    } else {
        Some(lead_trimmed.trim_end().to_string())
    }
}

/// Splits a pipe-delimited transform pipeline while honoring `\|` escapes so regex alternations
/// like `regex_replace:foo\|bar=>baz|upper` stay intact.
fn split_transform_pipeline(tf: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut chars = tf.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek() == Some(&'|') {
            chars.next();
            cur.push('|');
        } else if ch == '|' {
            if let Some(stage) = finalize_transform_stage(&cur) {
                parts.push(stage);
            }
            cur.clear();
        } else {
            cur.push(ch);
        }
    }
    if let Some(stage) = finalize_transform_stage(&cur) {
        parts.push(stage);
    }
    parts
}

fn cached_regex(pat: &str) -> Option<Regex> {
    static CACHE: OnceLock<RwLock<HashMap<String, Regex>>> = OnceLock::new();
    let lock = CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = lock.read() {
        if let Some(re) = guard.get(pat) {
            return Some(re.clone());
        }
    }
    let compiled = Regex::new(pat).ok()?;
    if let Ok(mut guard) = lock.write() {
        if guard.len() >= 512 {
            guard.clear();
        }
        guard.insert(pat.to_string(), compiled.clone());
    }
    Some(compiled)
}

/// Interpolates `${col}` / `${$.nested.path}` placeholders from the live source `RowRecord`.
pub fn render_row_template(template: &str, row: &RowRecord) -> String {
    if !template.contains("${") {
        return template.to_string();
    }
    static RE_ROW_TPL: OnceLock<Regex> = OnceLock::new();
    let re = RE_ROW_TPL.get_or_init(|| {
        Regex::new(r"\$\{([^}]+)\}").expect("valid row template regex")
    });
    re.replace_all(template, |caps: &regex::Captures| {
        let key = caps[1].trim();
        row.get_path(key)
            .and_then(|c| c.to_display_string())
            .unwrap_or_default()
    })
    .into_owned()
}

fn parse_any_timestamp_ms(raw: &str, tz: chrono_tz::Tz) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(trimmed, fmt) {
            if let Some(dt) = tz.from_local_datetime(&ndt).earliest() {
                return Some(dt.timestamp_millis());
            }
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        if let Some(ndt) = d.and_hms_opt(0, 0, 0) {
            if let Some(dt) = tz.from_local_datetime(&ndt).earliest() {
                return Some(dt.timestamp_millis());
            }
        }
    }
    None
}

#[cfg(test)]
pub(super) fn apply_single_transform(val: CellValue, transform: &str) -> CellValue {
    apply_single_transform_tz(val, transform, "Asia/Shanghai").unwrap()
}

/// Pads or truncates a string on the left (`left=true`) or right (`left=false`) to exact `target_len`
/// Unicode scalar values using `pad_str`, matching DataX `PadTransformer` semantics.
fn apply_pad_str(raw: &str, left: bool, target_len: usize, pad_str: &str) -> String {
    let cur_len = raw.chars().count();
    if target_len == 0 {
        return String::new();
    }
    if cur_len >= target_len {
        return raw.chars().take(target_len).collect();
    }
    let fill_unit: Vec<char> = if pad_str.is_empty() {
        vec![' ']
    } else {
        pad_str.chars().collect()
    };
    let needed = target_len - cur_len;
    let mut pad_chars = String::with_capacity(needed * 2);
    for i in 0..needed {
        pad_chars.push(fill_unit[i % fill_unit.len()]);
    }
    if left {
        format!("{}{}", pad_chars, raw)
    } else {
        format!("{}{}", raw, pad_chars)
    }
}

/// Replaces a character range `[start, start + len)` with `replacement` using overflow-safe
/// `saturating_add` arithmetic, matching DataX `ReplaceTransformer` (`dx_replace`) semantics.
fn apply_replace_range_str(raw: &str, start: usize, len: usize, replacement: &str) -> String {
    let chars: Vec<char> = raw.chars().collect();
    if start >= chars.len() {
        return raw.to_string();
    }
    let end = start.saturating_add(len).min(chars.len());
    let prefix: String = chars[..start].iter().collect();
    let suffix: String = chars[end..].iter().collect();
    format!("{}{}{}", prefix, replacement, suffix)
}

pub(super) fn apply_single_transform_tz(
    val: CellValue,
    transform: &str,
    timezone: &str,
) -> Result<CellValue> {
    let raw_lead = transform.trim_start();
    if let Some(prefix) = raw_lead.strip_prefix("prepend:") {
        let base = val.to_display_string().unwrap_or_default();
        return Ok(CellValue::String(format!("{}{}", prefix, base)));
    }
    if let Some(suffix) = raw_lead.strip_prefix("append:") {
        let base = val.to_display_string().unwrap_or_default();
        return Ok(CellValue::String(format!("{}{}", base, suffix)));
    }
    // DataX-compatible padding: `pad_left:<len>:<pad>`, `pad_right:<len>:<pad>`, `dx_pad:<l|r>:<len>:<pad>`
    if let Some(spec) = raw_lead
        .strip_prefix("pad_left:")
        .or_else(|| raw_lead.strip_prefix("pad_right:"))
    {
        let left = raw_lead.starts_with("pad_left:");
        if let Some((len_s, pad_s)) = spec.split_once(':') {
            if let Ok(target_len) = len_s.trim().parse::<usize>() {
                let base = val.to_display_string().unwrap_or_default();
                return Ok(CellValue::String(apply_pad_str(&base, left, target_len, pad_s)));
            }
        }
        return Ok(val);
    }
    if let Some(spec) = raw_lead.strip_prefix("dx_pad:") {
        let parts: Vec<&str> = spec.splitn(3, ':').collect();
        if parts.len() == 3 {
            let dir = parts[0].trim().to_ascii_lowercase();
            let left = matches!(dir.as_str(), "l" | "left");
            if let Ok(target_len) = parts[1].trim().parse::<usize>() {
                let base = val.to_display_string().unwrap_or_default();
                return Ok(CellValue::String(apply_pad_str(
                    &base,
                    left,
                    target_len,
                    parts[2],
                )));
            }
        }
        return Ok(val);
    }
    // DataX-compatible positional range replace: `replace_range:<start>:<len>:<repl>` / `dx_replace:<start>:<len>:<repl>`
    if let Some(spec) = raw_lead
        .strip_prefix("replace_range:")
        .or_else(|| raw_lead.strip_prefix("dx_replace:"))
    {
        let parts: Vec<&str> = spec.splitn(3, ':').collect();
        if parts.len() == 3 {
            if let (Ok(start), Ok(len)) = (
                parts[0].trim().parse::<usize>(),
                parts[1].trim().parse::<usize>(),
            ) {
                if let Some(base) = val.to_display_string() {
                    return Ok(CellValue::String(apply_replace_range_str(
                        &base,
                        start,
                        len,
                        parts[2],
                    )));
                }
            }
        }
        return Ok(val);
    }
    let t = raw_lead.trim_end();
    if t.eq_ignore_ascii_case("clear") {
        return Ok(CellValue::Null);
    }
    if t.eq_ignore_ascii_case("uuid") {
        return Ok(CellValue::String(uuid::Uuid::new_v4().to_string()));
    }
    if t.eq_ignore_ascii_case("bytes_to_string") || t.starts_with("bytes_to_string:") {
        let mode = t
            .split_once(':')
            .map(|(_, m)| m.trim().to_ascii_lowercase())
            .unwrap_or_else(|| "utf8".to_string());
        return Ok(match val {
            CellValue::Null => CellValue::Null,
            CellValue::Bytes(b) => match mode.as_str() {
                "hex" => CellValue::String(hex::encode(b)),
                "base64" => {
                    use base64::Engine as _;
                    CellValue::String(base64::engine::general_purpose::STANDARD.encode(b))
                }
                _ => CellValue::String(String::from_utf8_lossy(&b).into_owned()),
            },
            other => other
                .to_display_string()
                .map(CellValue::String)
                .unwrap_or(CellValue::Null),
        });
    }
    if t.eq_ignore_ascii_case("timestamp_to_epoch")
        || t.eq_ignore_ascii_case("timestamp_to_epoch:ms")
        || t.eq_ignore_ascii_case("timestamp_to_epoch:sec")
    {
        let as_sec = t.to_ascii_lowercase().ends_with(":sec");
        if let Some(s) = val.to_display_string() {
            let tz = parse_tz(timezone);
            if let Some(ms) = parse_any_timestamp_ms(&s, tz) {
                return Ok(CellValue::Int(if as_sec { ms / 1000 } else { ms }));
            }
        }
        return Ok(val);
    }
    if t.eq_ignore_ascii_case("epoch_to_timestamp")
        || t.eq_ignore_ascii_case("epoch_to_timestamp:ms")
        || t.eq_ignore_ascii_case("epoch_to_timestamp:sec")
    {
        let force_sec = t.to_ascii_lowercase().ends_with(":sec");
        let force_ms = t.to_ascii_lowercase().ends_with(":ms");
        let num_opt = match &val {
            CellValue::Int(i) => Some(*i),
            CellValue::UInt(u) => i64::try_from(*u).ok(),
            CellValue::String(s) | CellValue::Decimal(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        };
        if let Some(raw_num) = num_opt {
            // Auto-detect sec vs ms when unit not explicitly specified (>= 1e11 treated as ms)
            let is_ms = force_ms || (!force_sec && raw_num.abs() >= 100_000_000_000);
            let dt_utc = if is_ms {
                chrono::DateTime::from_timestamp_millis(raw_num)
            } else {
                chrono::DateTime::from_timestamp(raw_num, 0)
            };
            if let Some(dt) = dt_utc {
                let local = dt.with_timezone(&parse_tz(timezone));
                return Ok(CellValue::String(local.format("%Y-%m-%d %H:%M:%S").to_string()));
            }
        }
        return Ok(val);
    }
    if let Some(def_val) = t.strip_prefix("default:").or_else(|| t.strip_prefix("coalesce:")) {
        if val.is_null() {
            return Ok(CellValue::String(def_val.to_string()));
        }
        return Ok(val);
    }
    if let Some(len_str) = t.strip_prefix("truncate:") {
        if let (CellValue::String(s), Ok(max_len)) = (&val, len_str.parse::<usize>()) {
            return Ok(CellValue::String(s.chars().take(max_len).collect()));
        }
        return Ok(val);
    }
    if let Some(sub_spec) = t.strip_prefix("substring:") {
        if let Some(s) = val.to_display_string() {
            let parts: Vec<&str> = sub_spec.split(':').collect();
            if let Ok(start) = parts[0].trim().parse::<usize>() {
                let chars = s.chars().skip(start);
                let out: String = if let Some(len) = parts.get(1).and_then(|p| p.trim().parse::<usize>().ok()) {
                    chars.take(len).collect()
                } else {
                    chars.collect()
                };
                return Ok(CellValue::String(out));
            }
        }
        return Ok(val);
    }
    if let Some(rx_spec) = t.strip_prefix("regex_replace:") {
        if let Some(s) = val.to_display_string() {
            if let Some((pat, repl)) = rx_spec.split_once("=>").or_else(|| rx_spec.split_once(':')) {
                if let Some(re) = cached_regex(pat) {
                    return Ok(CellValue::String(re.replace_all(&s, repl).into_owned()));
                }
            }
        }
        return Ok(val);
    }
    if let Some(jpath) = t.strip_prefix("json_extract:") {
        if let Some(s) = val.to_display_string() {
            return Ok(json_extract_path(&s, jpath));
        }
        return Ok(CellValue::Null);
    }
    if let Some(fmt) = t.strip_prefix("date_format:") {
        if let CellValue::String(s) = &val {
            let trimmed = s.trim();
            if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S"))
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S%.f"))
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S"))
            {
                let mut out = String::new();
                if write!(&mut out, "{}", dt.format(fmt)).is_ok() {
                    return Ok(CellValue::String(out));
                }
            }
            if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
                if let Some(dt) = d.and_hms_opt(0, 0, 0) {
                    let mut out = String::new();
                    if write!(&mut out, "{}", dt.format(fmt)).is_ok() {
                        return Ok(CellValue::String(out));
                    }
                }
            }
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
                let mut out = String::new();
                if write!(&mut out, "{}", dt.format(fmt)).is_ok() {
                    return Ok(CellValue::String(out));
                }
            }
        }
        return Ok(val);
    }
    Ok(match (t.to_ascii_lowercase().as_str(), val) {
        ("trim", CellValue::String(s)) => CellValue::String(s.trim().to_string()),
        ("upper", CellValue::String(s)) => CellValue::String(s.to_uppercase()),
        ("lower", CellValue::String(s)) => CellValue::String(s.to_lowercase()),
        ("md5", v) => v
            .to_display_string()
            .map(|s| CellValue::String(md5_hex(s.as_bytes())))
            .unwrap_or(CellValue::Null),
        ("sha256", v) => v
            .to_display_string()
            .map(|s| CellValue::String(sha256_hex(s.as_bytes())))
            .unwrap_or(CellValue::Null),
        ("mask_phone", v) => v
            .to_display_string()
            .map(|s| CellValue::String(mask_phone_str(&s)))
            .unwrap_or(CellValue::Null),
        ("mask_idcard", v) => v
            .to_display_string()
            .map(|s| CellValue::String(mask_idcard_str(&s)))
            .unwrap_or(CellValue::Null),
        ("cast_int", CellValue::Null) => CellValue::Null,
        ("cast_int", CellValue::Int(i)) => CellValue::Int(i),
        ("cast_int", CellValue::UInt(u)) => {
            let i = i64::try_from(u).map_err(|_| {
                anyhow!("NUMERIC_OVERFLOW: 无符号整数 {} 超出 i64 范围", u)
            })?;
            CellValue::Int(i)
        }
        ("cast_int", CellValue::Float(f)) => {
            if !f.is_finite() || f < i64::MIN as f64 || f >= (i64::MAX as f64) {
                return Err(anyhow!("NUMERIC_OVERFLOW: 浮点数 {} 超出 i64 范围", f));
            }
            CellValue::Int(f as i64)
        }
        ("cast_int", v) => {
            let s = v.to_display_string().unwrap_or_default();
            CellValue::Int(rustcdc_connector_api::split_util::checked_i64_from_str(&s)?)
        }
        ("cast_float", CellValue::Null) => CellValue::Null,
        ("cast_float", CellValue::Float(f)) => {
            if !f.is_finite() {
                return Err(anyhow!("NUMERIC_OVERFLOW: 非有限浮点数 {}", f));
            }
            CellValue::Float(f)
        }
        ("cast_float", CellValue::Int(i)) => CellValue::Float(i as f64),
        ("cast_float", CellValue::UInt(u)) => CellValue::Float(u as f64),
        ("cast_float", v) => {
            let s = v.to_display_string().unwrap_or_default();
            CellValue::Float(rustcdc_connector_api::split_util::checked_f64_from_str(&s)?)
        }
        ("cast_string", v) => v
            .to_display_string()
            .map(CellValue::String)
            .unwrap_or(CellValue::Null),
        (_, other) => other,
    })
}

/// Converts empty string cells `""` into `CellValue::Null` when `empty_as_null` is enabled.
pub fn apply_empty_as_null(row: &mut RowRecord, empty_as_null: bool) {
    if !empty_as_null {
        return;
    }
    for val in &mut row.values {
        if let CellValue::String(s) = val {
            if s.is_empty() {
                *val = CellValue::Null;
            }
        }
    }
}

/// Re-decodes legacy mis-encoded string/bytes columns using `mandatory_encoding` (e.g. `GBK`, `GB18030`).
pub fn apply_mandatory_encoding(row: &mut RowRecord, encoding: Option<&str>) -> Result<()> {
    let Some(enc) = encoding.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    for val in &mut row.values {
        match val {
            CellValue::String(s) if !s.is_empty() => {
                *s = rustcdc_connector_api::split_util::rescue_latin1_string_with_encoding(s, enc)?;
            }
            CellValue::Bytes(b) if !b.is_empty() => {
                let decoded =
                    rustcdc_connector_api::split_util::decode_bytes_with_encoding(b, enc)?;
                *val = CellValue::String(decoded);
            }
            _ => {}
        }
    }
    Ok(())
}

/// Evaluates an offline `RowFilterExpr` against the mapped row (so post-transform filtering works)
/// while seamlessly falling back to raw source columns if the filter references an unmapped source field.
pub fn eval_offline_row_filter(
    filter: &RowFilterExpr,
    raw_row: &RowRecord,
    mapped_row: &RowRecord,
) -> bool {
    if let Some(res) = filter.eval(mapped_row) {
        return res;
    }
    if std::ptr::eq(raw_row, mapped_row) || raw_row.columns == mapped_row.columns {
        return false;
    }
    // Build a merged lookup view: mapped columns take precedence, raw source columns fill any absent fields.
    let mut cols = mapped_row.columns.clone();
    let mut vals = mapped_row.values.clone();
    for (c, v) in raw_row.columns.iter().zip(raw_row.values.iter()) {
        if !cols.iter().any(|existing| existing.eq_ignore_ascii_case(c)) {
            cols.push(c.clone());
            vals.push(v.clone());
        }
    }
    let merged = RowRecord {
        columns: cols,
        values: vals,
    };
    filter.eval(&merged).unwrap_or(false)
}

fn estimate_json_value_bytes(v: &serde_json::Value) -> usize {
    match v {
        serde_json::Value::Null => 4,
        serde_json::Value::Bool(_) => 5,
        serde_json::Value::Number(_) => 16,
        serde_json::Value::String(s) => s.len().saturating_add(2),
        serde_json::Value::Array(items) => items.iter().fold(2usize, |acc, it| {
            acc.saturating_add(estimate_json_value_bytes(it))
                .saturating_add(1)
        }),
        serde_json::Value::Object(map) => map.iter().fold(2usize, |acc, (k, val)| {
            acc.saturating_add(k.len())
                .saturating_add(estimate_json_value_bytes(val))
                .saturating_add(4)
        }),
    }
}

fn estimate_cell_value_bytes(val: &CellValue) -> usize {
    match val {
        CellValue::Null => 4,
        CellValue::Bool(_) => 5,
        CellValue::Int(_) | CellValue::UInt(_) => 12,
        CellValue::Float(_) => 16,
        CellValue::Decimal(s) | CellValue::String(s) => s.len().saturating_add(2),
        CellValue::Bytes(b) => b.len().saturating_mul(2).saturating_add(2),
        CellValue::Json(v) => estimate_json_value_bytes(v).saturating_add(2),
        CellValue::Array(items) => items.iter().fold(4usize, |acc, it| {
            acc.saturating_add(estimate_cell_value_bytes(it))
                .saturating_add(1)
        }),
        CellValue::Map(entries) => entries.iter().fold(4usize, |acc, (k, v)| {
            acc.saturating_add(k.len())
                .saturating_add(estimate_cell_value_bytes(v))
                .saturating_add(4)
        }),
    }
}

/// Estimates serialized byte size of a `RowRecord` for accurate MB/s rate limiting & flush byte caps
/// without allocating temporary JSON strings on the hot path.
pub fn estimate_row_bytes(row: &RowRecord) -> usize {
    let mut total = 16usize;
    for (col, val) in row.columns.iter().zip(row.values.iter()) {
        total = total
            .saturating_add(col.len())
            .saturating_add(6)
            .saturating_add(estimate_cell_value_bytes(val));
    }
    total
}

fn parse_tz(timezone: &str) -> chrono_tz::Tz {
    timezone.trim().parse::<chrono_tz::Tz>().unwrap_or(Shanghai)
}

/// Applies case strategy, excluded columns, NOT NULL enforcer, and optional WeData system metadata columns.
#[allow(clippy::too_many_arguments)]
pub fn prepare_realtime_target_row(
    row: &RowRecord,
    source_db: &str,
    source_table: &str,
    op: DmlOp,
    event_ts_ms: i64,
    case_strategy: CaseStrategy,
    excluded_columns: &[String],
    target_schema: Option<&TableSchema>,
    not_null_enforcer: NotNullEnforcer,
    sys_meta: &SystemMetadataConfig,
    timezone: &str,
) -> Result<Option<RowRecord>> {
    prepare_realtime_target_row_with_ds(
        row,
        None,
        source_db,
        source_table,
        op,
        event_ts_ms,
        case_strategy,
        excluded_columns,
        target_schema,
        not_null_enforcer,
        sys_meta,
        timezone,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn prepare_realtime_target_row_with_ds(
    row: &RowRecord,
    source_ds_id: Option<i64>,
    source_db: &str,
    source_table: &str,
    op: DmlOp,
    event_ts_ms: i64,
    case_strategy: CaseStrategy,
    excluded_columns: &[String],
    target_schema: Option<&TableSchema>,
    not_null_enforcer: NotNullEnforcer,
    sys_meta: &SystemMetadataConfig,
    timezone: &str,
) -> Result<Option<RowRecord>> {
    let mut cols = Vec::with_capacity(row.columns.len() + 5);
    let mut vals = Vec::with_capacity(row.values.len() + 5);

    for (src_col, val) in row.columns.iter().zip(row.values.iter()) {
        if excluded_columns
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(src_col))
        {
            continue;
        }
        let target_col = apply_case(src_col, case_strategy);
        let mut cell = val.clone();

        if cell.is_null() {
            if let Some(tcol_schema) = target_schema.and_then(|ts| ts.column(&target_col)) {
                let is_pk_col = target_schema
                    .map(|ts| {
                        ts.primary_keys
                            .iter()
                            .any(|pk| pk.eq_ignore_ascii_case(&target_col))
                    })
                    .unwrap_or(false);
                // DELETE rows (especially under MINIMAL row image) only need PK columns;
                // never drop or reject DELETE due to absent/null non-PK NOT NULL columns.
                if !tcol_schema.nullable && (op != DmlOp::Delete || is_pk_col) {
                    match not_null_enforcer {
                        NotNullEnforcer::Drop => return Ok(None),
                        NotNullEnforcer::Error => {
                            return Err(anyhow!(
                                "NOT NULL violation on column {}.{}",
                                source_table,
                                target_col
                            ))
                        }
                        NotNullEnforcer::Default => {
                            cell = default_zero_value_for_type(tcol_schema.data_type.as_str());
                        }
                    }
                }
            }
        }
        cols.push(target_col);
        vals.push(cell);
    }

    if sys_meta.enabled {
        let mut upsert_meta = |col_name: String, val: CellValue| {
            if let Some(pos) = cols.iter().position(|c| c.eq_ignore_ascii_case(&col_name)) {
                vals[pos] = val;
            } else {
                cols.push(col_name);
                vals.push(val);
            }
        };
        let tz = parse_tz(timezone);
        let now_tz = Utc::now().with_timezone(&tz);
        if sys_meta.include_processing_time {
            let pt_col = if sys_meta.processing_time_column.trim().is_empty() {
                "processing_time_wedata_di"
            } else {
                sys_meta.processing_time_column.trim()
            };
            upsert_meta(
                apply_case(pt_col, case_strategy),
                CellValue::String(now_tz.format("%Y-%m-%d %H:%M:%S%.3f").to_string()),
            );
        }
        if sys_meta.include_op_type {
            upsert_meta(
                apply_case("__op_type__", case_strategy),
                CellValue::String(
                    match op {
                        DmlOp::Insert => "I",
                        DmlOp::Update => "U",
                        DmlOp::Delete => "D",
                    }
                    .to_string(),
                ),
            );
        }
        if sys_meta.include_event_time {
            let ev_dt = chrono::DateTime::from_timestamp_millis(event_ts_ms)
                .unwrap_or_else(Utc::now)
                .with_timezone(&tz);
            upsert_meta(
                apply_case("__event_time__", case_strategy),
                CellValue::String(ev_dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string()),
            );
        }
        if sys_meta.include_source_db {
            upsert_meta(
                apply_case("__src_db__", case_strategy),
                CellValue::String(source_db.to_string()),
            );
        }
        if sys_meta.include_source_table {
            upsert_meta(
                apply_case("__src_table__", case_strategy),
                CellValue::String(source_table.to_string()),
            );
        }
        if sys_meta.include_source_ds_id {
            if let Some(ds_id) = source_ds_id {
                upsert_meta(
                    apply_case("__src_ds_id__", case_strategy),
                    CellValue::Int(ds_id),
                );
            }
        }
    }

    Ok(Some(RowRecord {
        columns: cols,
        values: vals,
    }))
}

pub(super) fn default_zero_value_for_type(dt: &str) -> CellValue {
    match dt.to_ascii_lowercase().as_str() {
        "boolean" | "bool" => CellValue::Bool(false),
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "largeint"
        | "int2" | "int4" | "int8" | "smallserial" | "serial" | "bigserial" => CellValue::Int(0),
        "float" | "double" | "float4" | "float8" | "real" | "double precision" | "decimal"
        | "decimalv3" | "numeric" => CellValue::Float(0.0),
        "date" | "datev2" => CellValue::String("1970-01-01".to_string()),
        "datetime"
        | "datetimev2"
        | "timestamp"
        | "timestamptz"
        | "timestamp with time zone"
        | "timestamp without time zone" => CellValue::String("1970-01-01 00:00:00".to_string()),
        "time" | "timetz" => CellValue::String("00:00:00".to_string()),
        "uuid" => CellValue::String("00000000-0000-0000-0000-000000000000".to_string()),
        "json" | "jsonb" => CellValue::Json(serde_json::json!({})),
        "bytea" | "binary" | "varbinary" | "blob" => CellValue::Bytes(Vec::new()),
        _ => CellValue::String(String::new()),
    }
}

/// Async dual token-bucket rate limiter enforcing simultaneous `rows/s` AND `MB/s` limits
/// (DataX `Channel.java` semantics: whichever constraint is tighter paces the batch).
#[derive(Clone)]
pub struct TokenBucketLimiter {
    rows_bucket: Option<Arc<Mutex<BucketState>>>,
    bytes_bucket: Option<Arc<Mutex<BucketState>>>,
}

struct BucketState {
    rate_per_sec: f64,
    capacity: f64,
    tokens: f64,
    last_refill: Instant,
}

impl BucketState {
    fn new(rate_per_sec: f64) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            rate_per_sec,
            capacity: rate_per_sec.max(1.0),
            tokens: rate_per_sec.max(1.0),
            last_refill: Instant::now(),
        }))
    }
}

impl TokenBucketLimiter {
    pub fn new(limit: i64, unit: RateLimitUnit) -> Self {
        if limit <= 0 {
            return Self {
                rows_bucket: None,
                bytes_bucket: None,
            };
        }
        match unit {
            RateLimitUnit::RowsPerSec => Self {
                rows_bucket: Some(BucketState::new(limit as f64)),
                bytes_bucket: None,
            },
            RateLimitUnit::MbPerSec => Self {
                rows_bucket: None,
                bytes_bucket: Some(BucketState::new((limit as f64) * 1024.0 * 1024.0)),
            },
        }
    }

    /// Creates a dual limiter where BOTH `rows_per_sec` and `mb_per_sec` can be active simultaneously.
    pub fn new_dual(rows_per_sec: Option<i64>, mb_per_sec: Option<f64>) -> Self {
        let rows_bucket = rows_per_sec
            .filter(|&r| r > 0)
            .map(|r| BucketState::new(r as f64));
        let bytes_bucket = mb_per_sec
            .filter(|&mb| mb.is_finite() && mb > 0.0)
            .map(|mb| BucketState::new(mb * 1024.0 * 1024.0));
        Self {
            rows_bucket,
            bytes_bucket,
        }
    }

    /// Builds a dual limiter from `OfflineChannelConfig`, combining legacy `(rate_limit, rate_limit_unit)`
    /// with optional explicit `rate_limit_rows_per_sec` and `rate_limit_mb_per_sec`.
    pub fn from_offline_channel(ch: &rustcdc_protocol::OfflineChannelConfig) -> Self {
        let mut rows_lim = ch.rate_limit_rows_per_sec.filter(|&r| r > 0);
        let mut mb_lim = ch.rate_limit_mb_per_sec.filter(|&m| m.is_finite() && m > 0.0);
        if ch.rate_limit > 0 {
            match ch.rate_limit_unit {
                RateLimitUnit::RowsPerSec => {
                    rows_lim = Some(rows_lim.map(|r| r.min(ch.rate_limit)).unwrap_or(ch.rate_limit));
                }
                RateLimitUnit::MbPerSec => {
                    let legacy_mb = ch.rate_limit as f64;
                    mb_lim = Some(mb_lim.map(|m| m.min(legacy_mb)).unwrap_or(legacy_mb));
                }
            }
        }
        Self::new_dual(rows_lim, mb_lim)
    }

    pub async fn acquire(&self, rows: usize, approx_bytes: usize) {
        let (_tx, mut rx) = watch::channel(false);
        let _ = self.acquire_cancellable(rows, approx_bytes, &mut rx).await;
    }

    async fn acquire_bucket(
        bucket: &Arc<Mutex<BucketState>>,
        cost: f64,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        if cost <= 0.0 {
            return !*stop_rx.borrow();
        }
        let mut remaining = cost;
        while remaining > 0.0 {
            if *stop_rx.borrow() {
                return false;
            }
            let wait_dur = {
                let mut st = bucket.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(st.last_refill).as_secs_f64();
                st.tokens = (st.tokens + elapsed * st.rate_per_sec).min(st.capacity);
                st.last_refill = now;
                if st.tokens >= remaining {
                    st.tokens -= remaining;
                    return true;
                }
                // Consume whatever tokens are available even when remaining > capacity, preventing livelock
                if st.tokens > 0.0 {
                    remaining -= st.tokens;
                    st.tokens = 0.0;
                }
                let next_chunk = remaining.min(st.capacity);
                Duration::from_secs_f64((next_chunk / st.rate_per_sec).clamp(0.005, 2.0))
            };
            tokio::select! {
                _ = tokio::time::sleep(wait_dur) => {}
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Acquires rate-limit tokens across both row and byte buckets (when configured) while remaining
    /// interruptible by `stop_rx`. Returns `false` if cancelled.
    pub async fn acquire_cancellable(
        &self,
        rows: usize,
        approx_bytes: usize,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        if *stop_rx.borrow() {
            return false;
        }
        if let Some(rb) = &self.rows_bucket {
            if !Self::acquire_bucket(rb, rows as f64, stop_rx).await {
                return false;
            }
        }
        if let Some(bb) = &self.bytes_bucket {
            if !Self::acquire_bucket(bb, approx_bytes as f64, stop_rx).await {
                return false;
            }
        }
        !*stop_rx.borrow()
    }
}
