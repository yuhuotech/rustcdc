use anyhow::{anyhow, Result};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use chrono_tz::Asia::Shanghai;
use cron::Schedule;
use std::str::FromStr;

/// Returns today's business date (`YYYY-MM-DD`) in `Asia/Shanghai` (UTC+8).
pub fn shanghai_today_biz_date() -> String {
    Utc::now()
        .with_timezone(&Shanghai)
        .format("%Y-%m-%d")
        .to_string()
}

pub fn shanghai_biz_date_for(rfc3339: Option<&str>) -> String {
    rfc3339
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Shanghai).format("%Y-%m-%d").to_string())
        .unwrap_or_else(shanghai_today_biz_date)
}

fn shanghai_start_of_day(d: NaiveDate) -> DateTime<chrono_tz::Tz> {
    let midnight = d.and_hms_opt(0, 0, 0).expect("valid midnight");
    Shanghai
        .from_local_datetime(&midnight)
        .earliest()
        .or_else(|| {
            // Handle 1986-1991 China DST spring-forward dates where 00:00:00 did not exist
            let one_am = d.and_hms_opt(1, 0, 0).expect("valid 01:00:00");
            Shanghai.from_local_datetime(&one_am).earliest()
        })
        .expect("01:00:00 is always representable in Asia/Shanghai")
}

fn shanghai_end_of_day(d: NaiveDate) -> DateTime<chrono_tz::Tz> {
    let end = d.and_hms_opt(23, 59, 59).expect("valid 23:59:59");
    Shanghai
        .from_local_datetime(&end)
        .latest()
        .or_else(|| {
            let prev = d.and_hms_opt(22, 59, 59).expect("valid 22:59:59");
            Shanghai.from_local_datetime(&prev).latest()
        })
        .expect("22:59:59 is always representable in Asia/Shanghai")
}

fn map_unix_dow_num(n: u8) -> Result<u8> {
    match n {
        0 | 7 => Ok(1),
        1..=6 => Ok(n + 1),
        _ => Err(anyhow!("无效的 Unix 星期值 '{}'", n)),
    }
}

/// Translates 5-field standard Unix day-of-week numeric tokens (`0|7` = Sun, `1..=6` = Mon..Sat)
/// to Quartz day-of-week numbers (`1` = Sun, `2..=7` = Mon..Sat) expected by `cron` 0.13.
fn translate_unix_dow_to_quartz(dow: &str) -> Result<String> {
    if dow == "*" || dow == "?" {
        return Ok(dow.to_string());
    }
    let mut out_parts = Vec::new();
    for item in dow.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let (base, step_opt) = match item.split_once('/') {
            Some((b, s)) => (b, Some(s)),
            None => (item, None),
        };
        if base == "*" || base == "?" {
            match step_opt {
                Some(s) => out_parts.push(format!("{}/{}", base, s)),
                None => out_parts.push(base.to_string()),
            }
            continue;
        }
        if let Some((a_s, b_s)) = base.split_once('-') {
            if let (Ok(a), Ok(b)) = (a_s.parse::<u8>(), b_s.parse::<u8>()) {
                if a > 7 || b > 7 {
                    return Err(anyhow!("无效的星期范围 '{}'", item));
                }
                if (a == 0 && b == 7) || (a == 1 && b == 7) || (a == 0 && b == 6) {
                    if let Some(s) = step_opt {
                        let step: usize = s
                            .parse::<usize>()
                            .map_err(|_| anyhow!("无效的步长 '{}'", s))
                            .and_then(|v| {
                                if v == 0 {
                                    Err(anyhow!("步长不能为 0"))
                                } else {
                                    Ok(v)
                                }
                            })?;
                        let mut seen = Vec::new();
                        for d in (a..=b).step_by(step) {
                            let q = map_unix_dow_num(d)?;
                            if !seen.contains(&q) {
                                seen.push(q);
                                out_parts.push(q.to_string());
                            }
                        }
                    } else {
                        out_parts.push("1-7".to_string());
                    }
                } else if a <= b && b <= 6 {
                    let qa = map_unix_dow_num(a)?;
                    let qb = map_unix_dow_num(b)?;
                    let mapped = match step_opt {
                        Some(s) => format!("{}-{}/{}", qa, qb, s),
                        None => format!("{}-{}", qa, qb),
                    };
                    out_parts.push(mapped);
                } else if a == 7 && b == 7 {
                    out_parts.push("1".to_string());
                } else {
                    // Wrap-around ranges like `5-7` (Fri..Sun) or `5-0`: expand cleanly
                    let step: usize = step_opt
                        .map(|s| {
                            s.parse::<usize>()
                                .map_err(|_| anyhow!("无效的步长 '{}'", s))
                                .and_then(|v| {
                                    if v == 0 {
                                        Err(anyhow!("步长不能为 0"))
                                    } else {
                                        Ok(v)
                                    }
                                })
                        })
                        .transpose()?
                        .unwrap_or(1);
                    let start = a % 7;
                    let end = b % 7;
                    let mut cur = start;
                    let mut seq = Vec::new();
                    for _ in 0..8 {
                        seq.push(cur);
                        if cur == end {
                            break;
                        }
                        cur = (cur + 1) % 7;
                    }
                    for d in seq.into_iter().step_by(step) {
                        out_parts.push(map_unix_dow_num(d)?.to_string());
                    }
                }
            } else {
                // Named range like MON-FRI
                out_parts.push(item.to_string());
            }
            continue;
        }
        if let Ok(n) = base.parse::<u8>() {
            let q = map_unix_dow_num(n)?;
            match step_opt {
                Some(s) => out_parts.push(format!("{}/{}", q, s)),
                None => out_parts.push(q.to_string()),
            }
        } else {
            // Named day like MON, SUN, etc.
            out_parts.push(item.to_string());
        }
    }
    Ok(out_parts.join(","))
}

/// Normalizes 5-field standard Unix cron or 6/7-field Quartz cron into the 6/7-field format expected by `cron` crate.
pub fn normalize_cron_expr(expr: &str) -> Result<String> {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    match parts.len() {
        5 => {
            // min hour dom month dow -> 0 min hour dom month dow *
            let dom = parts[2];
            let dow = if parts[4] == "*" && dom == "*" {
                "?".to_string()
            } else {
                translate_unix_dow_to_quartz(parts[4])?
            };
            let dom_norm = if dom == "*" && dow != "*" && dow != "?" {
                "?"
            } else {
                dom
            };
            Ok(format!(
                "0 {} {} {} {} {} *",
                parts[0], parts[1], dom_norm, parts[3], dow
            ))
        }
        6 => Ok(format!("{} *", parts.join(" "))),
        7 => Ok(parts.join(" ")),
        _ => Err(anyhow!(
            "无效的 Cron 表达式 '{}'（应为 5、6 或 7 段）",
            expr
        )),
    }
}

pub fn build_cron_from_schedule(sched: &serde_json::Value) -> Option<String> {
    if let Some(expr) = sched.get("cron_expression").and_then(|v| v.as_str()) {
        if !expr.trim().is_empty() {
            return Some(expr.trim().to_string());
        }
    }
    let cycle = sched
        .get("cycle")
        .and_then(|v| v.as_str())
        .unwrap_or("day");
    let exec_time = sched
        .get("execution_time")
        .and_then(|v| v.as_str())
        .unwrap_or("00:00");
    let (hh, mm) = exec_time
        .split_once(':')
        .and_then(|(h, m)| Some((h.parse::<u32>().ok()?, m.parse::<u32>().ok()?)))
        .unwrap_or((0, 0));

    match cycle {
        "minute" => Some("0 */5 * * * ? *".to_string()),
        "hour" => Some(format!("0 {} * * * ? *", mm)),
        "day" => Some(format!("0 {} {} * * ? *", mm, hh)),
        "week" => Some(format!("0 {} {} ? * MON *", mm, hh)),
        "month" => Some(format!("0 {} {} 1 * ? *", mm, hh)),
        _ => Some(format!("0 {} {} * * ? *", mm, hh)),
    }
}

/// Computes the next UTC run time strictly after `after_utc`, honoring Asia/Shanghai schedule timezone and effective dates.
pub fn compute_next_run_at(
    sched: &serde_json::Value,
    after_utc: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>> {
    if sched.get("schedule_type").and_then(|v| v.as_str()) == Some("once") {
        return Ok(None);
    }
    let Some(raw) = build_cron_from_schedule(sched) else {
        return Ok(None);
    };
    let normalized = normalize_cron_expr(&raw)?;
    let schedule = Schedule::from_str(&normalized)
        .map_err(|e| anyhow!("Cron 表达式 '{}' 解析失败: {}", raw, e))?;

    let after_local = after_utc.with_timezone(&Shanghai);
    let mut next_opt = schedule.after(&after_local).next();

    if let Some(start_s) = sched.get("effective_start_date").and_then(|v| v.as_str()) {
        if let Ok(d) = NaiveDate::parse_from_str(start_s.trim(), "%Y-%m-%d") {
            let start_dt = shanghai_start_of_day(d);
            if next_opt.is_some_and(|n| n < start_dt) {
                next_opt = schedule.after(&(start_dt - chrono::Duration::seconds(1))).next();
            }
        }
    }
    if let Some(end_s) = sched.get("effective_end_date").and_then(|v| v.as_str()) {
        if let Ok(d) = NaiveDate::parse_from_str(end_s.trim(), "%Y-%m-%d") {
            let end_dt = shanghai_end_of_day(d);
            if next_opt.is_some_and(|n| n > end_dt) {
                return Ok(None);
            }
        }
    }

    Ok(next_opt.map(|dt| dt.with_timezone(&Utc)))
}

/// Expands scheduled occurrences between `start_date` and `end_date` (inclusive, Asia/Shanghai) for backfill.
pub fn expand_backfill_occurrences(
    sched: &serde_json::Value,
    start_date: &str,
    end_date: &str,
    max_instances: usize,
) -> Result<Vec<(String, DateTime<Utc>)>> {
    let sd = NaiveDate::parse_from_str(start_date.trim(), "%Y-%m-%d")
        .map_err(|_| anyhow!("无效的开始日期 '{}'，应为 YYYY-MM-DD", start_date))?;
    let ed = NaiveDate::parse_from_str(end_date.trim(), "%Y-%m-%d")
        .map_err(|_| anyhow!("无效的结束日期 '{}'，应为 YYYY-MM-DD", end_date))?;
    if ed < sd {
        return Err(anyhow!("结束日期不能早于开始日期"));
    }

    let raw = build_cron_from_schedule(sched).unwrap_or_else(|| "0 0 0 * * ? *".to_string());
    let normalized = normalize_cron_expr(&raw)?;
    let schedule = Schedule::from_str(&normalized)
        .map_err(|e| anyhow!("Cron 表达式 '{}' 解析失败: {}", raw, e))?;

    let start_local = shanghai_start_of_day(sd);
    let end_local = shanghai_end_of_day(ed);

    let mut out = Vec::new();
    for dt in schedule.after(&(start_local - chrono::Duration::seconds(1))) {
        if dt > end_local {
            break;
        }
        if out.len() >= max_instances {
            return Err(anyhow!(
                "补数区间产生的实例数超过上限 ({})，请缩小日期范围",
                max_instances
            ));
        }
        let biz_date = dt.format("%Y-%m-%d").to_string();
        out.push((biz_date, dt.with_timezone(&Utc)));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cron_next_and_backfill_expand_work() {
        let sched = serde_json::json!({
            "schedule_type": "periodic",
            "cycle": "day",
            "execution_time": "02:30"
        });
        let next = compute_next_run_at(&sched, Utc::now()).unwrap();
        assert!(next.is_some());

        let runs = expand_backfill_occurrences(&sched, "2026-12-01", "2026-12-05", 50).unwrap();
        assert_eq!(runs.len(), 5);
        assert_eq!(runs[0].0, "2026-12-01");
        assert_eq!(runs[4].0, "2026-12-05");
    }

    #[test]
    fn unix_dow_translation_and_shanghai_dst_safety() {
        use chrono::Datelike;

        // 5-field Unix dow: 0|7 -> Sunday(1), 1 -> Monday(2), 1-5 -> 2-6, 5-7 -> 6,7,1
        assert_eq!(normalize_cron_expr("0 2 * * 0").unwrap(), "0 0 2 ? * 1 *");
        assert_eq!(normalize_cron_expr("0 2 * * 7").unwrap(), "0 0 2 ? * 1 *");
        assert_eq!(normalize_cron_expr("0 2 * * 1").unwrap(), "0 0 2 ? * 2 *");
        assert_eq!(normalize_cron_expr("0 2 * * 1-5").unwrap(), "0 0 2 ? * 2-6 *");
        assert_eq!(normalize_cron_expr("0 2 * * 5-7").unwrap(), "0 0 2 ? * 6,7,1 *");
        assert_eq!(
            normalize_cron_expr("0 2 * * MON-FRI").unwrap(),
            "0 0 2 ? * MON-FRI *"
        );

        // Verify parsed schedule actually fires on Sunday for `0 2 * * 0` and Monday for `0 2 * * 1`
        let sun_sched = Schedule::from_str(&normalize_cron_expr("0 2 * * 0").unwrap()).unwrap();
        let sun_next = sun_sched.upcoming(Shanghai).next().unwrap();
        assert_eq!(sun_next.weekday(), chrono::Weekday::Sun);
        let mon_sched = Schedule::from_str(&normalize_cron_expr("0 2 * * 1").unwrap()).unwrap();
        let mon_next = mon_sched.upcoming(Shanghai).next().unwrap();
        assert_eq!(mon_next.weekday(), chrono::Weekday::Mon);

        // 1986-05-04 midnight did not exist in Asia/Shanghai (DST spring-forward): must not panic
        let sched = serde_json::json!({
            "schedule_type": "periodic",
            "cycle": "day",
            "execution_time": "03:00"
        });
        let dst_runs =
            expand_backfill_occurrences(&sched, "1986-05-04", "1986-05-05", 10).unwrap();
        assert_eq!(dst_runs.len(), 2);
        assert_eq!(dst_runs[0].0, "1986-05-04");
        assert_eq!(dst_runs[1].0, "1986-05-05");

        // Stepped full-week Unix DOW `1-7/2` means Mon(1),Wed(3),Fri(5),Sun(7) -> Quartz 2,4,6,1
        assert_eq!(
            normalize_cron_expr("0 2 * * 1-7/2").unwrap(),
            "0 0 2 ? * 2,4,6,1 *"
        );
        // `0-6/2` means Sun(0),Tue(2),Thu(4),Sat(6) -> Quartz 1,3,5,7
        assert_eq!(
            normalize_cron_expr("0 2 * * 0-6/2").unwrap(),
            "0 0 2 ? * 1,3,5,7 *"
        );
    }
}
