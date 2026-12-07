use anyhow::{anyhow, Result};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use chrono_tz::Asia::Shanghai;
use cron::Schedule;
use std::str::FromStr;

/// Normalizes 5-field standard Unix cron or 6/7-field Quartz cron into the 6/7-field format expected by `cron` crate.
pub fn normalize_cron_expr(expr: &str) -> Result<String> {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    match parts.len() {
        5 => {
            // min hour dom month dow -> 0 min hour dom month dow *
            let dom = parts[2];
            let dow = if parts[4] == "*" && dom == "*" {
                "?"
            } else {
                parts[4]
            };
            let dom_norm = if dom == "*" && dow != "*" && dow != "?" {
                "?"
            } else {
                dom
            };
            Ok(format!("0 {} {} {} {} {} *", parts[0], parts[1], dom_norm, parts[3], dow))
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
            let start_dt = Shanghai
                .from_local_datetime(&d.and_hms_opt(0, 0, 0).unwrap())
                .earliest()
                .unwrap();
            if next_opt.is_some_and(|n| n < start_dt) {
                next_opt = schedule.after(&(start_dt - chrono::Duration::seconds(1))).next();
            }
        }
    }
    if let Some(end_s) = sched.get("effective_end_date").and_then(|v| v.as_str()) {
        if let Ok(d) = NaiveDate::parse_from_str(end_s.trim(), "%Y-%m-%d") {
            let end_dt = Shanghai
                .from_local_datetime(&d.and_hms_opt(23, 59, 59).unwrap())
                .latest()
                .unwrap();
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

    let start_local = Shanghai
        .from_local_datetime(&sd.and_hms_opt(0, 0, 0).unwrap())
        .earliest()
        .unwrap();
    let end_local = Shanghai
        .from_local_datetime(&ed.and_hms_opt(23, 59, 59).unwrap())
        .latest()
        .unwrap();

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
}
