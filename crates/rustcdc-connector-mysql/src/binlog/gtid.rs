use anyhow::{anyhow, Context, Result};

/// Parses MySQL `Executed_Gtid_Set` string (e.g. `uuid1:1-10:15-20,uuid2:1-5`) into `Sid` packets.
/// Note: MySQL's wire protocol uses half-open intervals `[start, end)`, so `1-10` encodes as `(1, 11)`.
pub fn parse_gtid_set_to_sids(gtid_set: &str) -> Result<Vec<mysql_async::Sid<'static>>> {
    let cleaned = gtid_set.replace(['\n', '\r', ' '], "");
    if cleaned.is_empty() {
        return Ok(Vec::new());
    }
    let mut sids = Vec::new();
    for part in cleaned.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let mut segments = part.split(':');
        let uuid_str = segments
            .next()
            .ok_or_else(|| anyhow!("invalid GTID segment: {}", part))?;
        let hex_str = uuid_str.replace('-', "");
        if hex_str.len() != 32 || !hex_str.is_ascii() {
            return Err(anyhow!("invalid GTID UUID: {}", uuid_str));
        }
        let mut uuid_bytes = [0u8; 16];
        for (i, slot) in uuid_bytes.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hex_str[i * 2..i * 2 + 2], 16)
                .with_context(|| format!("invalid hex in GTID UUID: {}", uuid_str))?;
        }
        let mut intervals = Vec::new();
        for range_str in segments {
            if range_str.is_empty() {
                continue;
            }
            let (start, end_inclusive) = if let Some((a, b)) = range_str.split_once('-') {
                (a.parse::<u64>()?, b.parse::<u64>()?)
            } else {
                let single = range_str.parse::<u64>()?;
                (single, single)
            };
            // Half-open [start, end_inclusive + 1)
            let interval =
                mysql_async::GnoInterval::check_and_new(start, end_inclusive.saturating_add(1))
                    .map_err(|e| anyhow!("invalid GTID interval {}: {}", range_str, e))?;
            intervals.push(interval);
        }
        if !intervals.is_empty() {
            sids.push(mysql_async::Sid::new(uuid_bytes).with_intervals(intervals));
        }
    }
    Ok(sids)
}
fn coalesce_gtid_intervals(ivs: &mut Vec<(u64, u64)>) {
    if ivs.len() <= 1 {
        return;
    }
    ivs.sort_by_key(|x| x.0);
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ivs.len());
    for (s, e) in ivs.drain(..) {
        if let Some(last) = merged.last_mut() {
            if s <= last.1.saturating_add(1) {
                last.1 = last.1.max(e);
                continue;
            }
        }
        merged.push((s, e));
    }
    *ivs = merged;
}

/// Appends or extends a single `(uuid, gno)` into a MySQL GTID set string safely.
pub fn merge_single_gtid(existing: Option<&str>, uuid: &str, gno: u64) -> String {
    let mut entries: Vec<(String, Vec<(u64, u64)>)> = Vec::new();
    if let Some(raw) = existing {
        for part in raw.replace(['\n', '\r', ' '], "").split(',') {
            if part.is_empty() {
                continue;
            }
            let mut segs = part.split(':');
            if let Some(u) = segs.next().filter(|s| !s.is_empty()) {
                let mut ivs = Vec::new();
                for s in segs {
                    if let Some((a, b)) = s.split_once('-') {
                        if let (Ok(sa), Ok(sb)) = (a.parse::<u64>(), b.parse::<u64>()) {
                            if sa <= sb {
                                ivs.push((sa, sb));
                            }
                        }
                    } else if let Ok(v) = s.parse::<u64>() {
                        ivs.push((v, v));
                    }
                }
                if ivs.is_empty() {
                    continue;
                }
                if let Some((_, prev_ivs)) =
                    entries.iter_mut().find(|(eu, _)| eu.eq_ignore_ascii_case(u))
                {
                    prev_ivs.extend(ivs);
                    coalesce_gtid_intervals(prev_ivs);
                } else {
                    coalesce_gtid_intervals(&mut ivs);
                    entries.push((u.to_string(), ivs));
                }
            }
        }
    }

    if let Some((_, ivs)) = entries.iter_mut().find(|(u, _)| u.eq_ignore_ascii_case(uuid)) {
        ivs.push((gno, gno));
        coalesce_gtid_intervals(ivs);
    } else {
        entries.push((uuid.to_string(), vec![(gno, gno)]));
    }

    entries
        .into_iter()
        .filter(|(_, ivs)| !ivs.is_empty())
        .map(|(u, ivs)| {
            let iv_str = ivs
                .into_iter()
                .map(|(a, b)| {
                    if a == b {
                        a.to_string()
                    } else {
                        format!("{}-{}", a, b)
                    }
                })
                .collect::<Vec<_>>()
                .join(":");
            format!("{}:{}", u, iv_str)
        })
        .collect::<Vec<_>>()
        .join(",")
}
