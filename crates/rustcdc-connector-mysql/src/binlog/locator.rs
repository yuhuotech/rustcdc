use crate::client::BinaryLogFile;
use anyhow::{anyhow, Context, Result};
use futures::StreamExt;
use mysql_async::binlog::events::EventData;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, OptsBuilder, SslOpts};
use rustcdc_protocol::DataSourceSpec;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{debug, warn};

/// Safety margin (5 minutes): if the located binlog file was created within this window before
/// `target_ts_ms`, step back one file so long-running transactions spanning a binlog rotation or
/// minor NTP clock skew are never skipped.
pub const BINLOG_LOCATOR_SAFETY_MARGIN_MS: i64 = 5 * 60 * 1000;

/// Result of locating the starting binlog file for `StartupMode::Timestamp`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedBinlogFile {
    pub file: String,
    pub file_index: usize,
    pub total_files: usize,
    pub probed_start_ts_ms: Option<i64>,
    pub probes_executed: usize,
    pub earliest_file_after_target: bool,
}

/// Binary-searches `logs` (ordered oldest -> newest as returned by `SHOW BINARY LOGS`) for the
/// latest binlog file whose start timestamp is strictly `< target_ts_ms`, stepping back one file
/// when the gap to `target_ts_ms` is narrower than `BINLOG_LOCATOR_SAFETY_MARGIN_MS`.
///
/// Any probe returning `None` converges conservatively leftward so transient probe errors never
/// skip valid events.
pub async fn binary_search_binlog_for_timestamp<F, Fut>(
    logs: &[BinaryLogFile],
    target_ts_ms: i64,
    mut probe_start_ts_ms: F,
) -> Result<LocatedBinlogFile>
where
    F: FnMut(usize, &str) -> Fut,
    Fut: std::future::Future<Output = Option<i64>>,
{
    if logs.is_empty() {
        return Err(anyhow!("SHOW BINARY LOGS returned empty"));
    }
    if logs.len() == 1 {
        let ts_opt = probe_start_ts_ms(0, &logs[0].name).await;
        let earliest_after = ts_opt.is_some_and(|t| t > target_ts_ms);
        return Ok(LocatedBinlogFile {
            file: logs[0].name.clone(),
            file_index: 0,
            total_files: 1,
            probed_start_ts_ms: ts_opt,
            probes_executed: 1,
            earliest_file_after_target: earliest_after,
        });
    }

    let mut lo: usize = 0;
    let mut hi: usize = logs.len() - 1;
    let mut best: Option<(usize, i64)> = None;
    let mut cache: HashMap<usize, Option<i64>> = HashMap::new();
    let mut probes: usize = 0;

    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let ts_opt = if let Some(cached) = cache.get(&mid) {
            *cached
        } else {
            probes += 1;
            let v = probe_start_ts_ms(mid, &logs[mid].name).await;
            cache.insert(mid, v);
            v
        };

        match ts_opt {
            Some(ts) if ts < target_ts_ms => {
                best = Some((mid, ts));
                lo = mid + 1;
            }
            Some(_) | None => {
                if mid == 0 {
                    break;
                }
                hi = mid - 1;
            }
        }
    }

    if let Some((mut idx, start_ts)) = best {
        let mut anchored_ts = Some(start_ts);
        if idx > 0 && target_ts_ms.saturating_sub(start_ts) < BINLOG_LOCATOR_SAFETY_MARGIN_MS {
            idx -= 1;
            anchored_ts = cache.get(&idx).copied().flatten().or(Some(start_ts));
        }
        return Ok(LocatedBinlogFile {
            file: logs[idx].name.clone(),
            file_index: idx,
            total_files: logs.len(),
            probed_start_ts_ms: anchored_ts,
            probes_executed: probes,
            earliest_file_after_target: false,
        });
    }

    let earliest_ts = cache.get(&0).copied().flatten();
    let earliest_after = earliest_ts.is_some_and(|t| t > target_ts_ms);
    Ok(LocatedBinlogFile {
        file: logs[0].name.clone(),
        file_index: 0,
        total_files: logs.len(),
        probed_start_ts_ms: earliest_ts,
        probes_executed: probes,
        earliest_file_after_target: earliest_after,
    })
}

/// Probes the creation / first-event timestamp (in Unix ms) of a single MySQL binlog file by
/// opening a lightweight `COM_BINLOG_DUMP` at `pos=4` and reading only the `FormatDescriptionEvent`
/// header (1-2 packets, never blocking on idle tail files).
pub async fn probe_binlog_file_start_ts_ms(
    ds: &DataSourceSpec,
    server_id: u32,
    filename: &str,
) -> Result<Option<i64>> {
    let (binlog_host, binlog_port) = crate::binlog::MysqlBinlogConsumer::resolve_binlog_endpoint(ds);
    let mut opts = OptsBuilder::default()
        .ip_or_hostname(binlog_host.clone())
        .tcp_port(binlog_port)
        .user(Some(ds.username.clone()))
        .pass(Some(ds.password.clone()))
        .max_allowed_packet(Some(64 * 1024 * 1024));
    if ds.verify_ssl {
        opts = opts.ssl_opts(SslOpts::default());
    }
    let mut conn = tokio::time::timeout(Duration::from_secs(10), Conn::new(opts))
        .await
        .map_err(|_| anyhow!("Binlog locator connect timed out: {}:{}", binlog_host, binlog_port))?
        .with_context(|| format!("Binlog locator connect failed: {}:{}", binlog_host, binlog_port))?;

    let _ = conn
        .query_drop("SET @master_binlog_checksum = @@global.binlog_checksum")
        .await;
    let _ = conn
        .query_drop("SET @source_binlog_checksum = @@global.binlog_checksum")
        .await;

    let req = BinlogStreamRequest::new(server_id)
        .with_filename(filename.as_bytes())
        .with_pos(4);
    let mut stream = tokio::time::timeout(Duration::from_secs(10), conn.get_binlog_stream(req))
        .await
        .map_err(|_| anyhow!("Binlog locator dump open timed out for {}", filename))?
        .with_context(|| format!("Binlog locator dump open failed for {}", filename))?;

    let mut seen_fde = false;
    for _ in 0..16 {
        // After FDE (if its timestamp was unexpectedly 0), use a short 500ms budget so an idle
        // active tail binlog file never stalls startup waiting for new writes.
        let step_timeout = if seen_fde {
            Duration::from_millis(500)
        } else {
            Duration::from_secs(3)
        };
        let next_item = match tokio::time::timeout(step_timeout, stream.next()).await {
            Ok(Some(ev_res)) => ev_res,
            Ok(None) | Err(_) => break,
        };
        let ev = match next_item {
            Ok(e) => e,
            Err(e) => {
                debug!("Binlog locator decode error on {}: {}", filename, e);
                break;
            }
        };
        let header = ev.header();
        let raw_ts = header.timestamp();
        let next_log_pos = header.log_pos();
        // Skip pre-FDE Fake RotateEvent (`timestamp == 0 && log_pos == 0`).
        if raw_ts == 0 && next_log_pos == 0 {
            continue;
        }
        if let Ok(Some(data)) = ev.read_data() {
            match data {
                EventData::FormatDescriptionEvent(fde) => {
                    seen_fde = true;
                    let created = fde.create_timestamp();
                    let ts_secs = if created > 0 { created } else { raw_ts };
                    if ts_secs > 0 {
                        return Ok(Some((ts_secs as i64) * 1000));
                    }
                    continue;
                }
                EventData::RotateEvent(_) if raw_ts == 0 => continue,
                _ => {}
            }
        }
        if raw_ts > 0 {
            return Ok(Some((raw_ts as i64) * 1000));
        }
    }
    Ok(None)
}

/// Locates the optimal starting binlog file for `StartupMode::Timestamp` via O(log N) binary
/// search over `SHOW BINARY LOGS`.
pub async fn locate_binlog_file_for_timestamp(
    ds: &DataSourceSpec,
    server_id: u32,
    logs: &[BinaryLogFile],
    target_ts_ms: i64,
) -> Result<LocatedBinlogFile> {
    binary_search_binlog_for_timestamp(logs, target_ts_ms, |_idx, file_name| {
        let ds_c = ds.clone();
        let fname = file_name.to_string();
        async move {
            match probe_binlog_file_start_ts_ms(&ds_c, server_id, &fname).await {
                Ok(ts) => {
                    debug!(
                        "Binlog locator probed {} -> start_ts_ms={:?}",
                        fname, ts
                    );
                    ts
                }
                Err(e) => {
                    warn!(
                        "Binlog locator failed probing {} (converging conservatively leftward): {}",
                        fname, e
                    );
                    None
                }
            }
        }
    })
    .await
}
