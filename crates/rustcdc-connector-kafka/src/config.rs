use crate::protocol::KafkaProtocolError;
use anyhow::{anyhow, Result};
use std::collections::BTreeMap;

pub(crate) const CLIENT_ID: &str = "rustcdc";
pub(crate) const DEFAULT_PRODUCE_BATCH_BYTES: usize = 850 * 1024;
pub(crate) const MAX_FETCH_BYTES: i32 = 32 * 1024 * 1024;
pub(crate) const DEFAULT_SPLIT_FETCH_BYTES: i32 = 4 * 1024 * 1024;
pub(crate) const DEFAULT_STREAM_FETCH_BYTES: i32 = 2 * 1024 * 1024;
pub(crate) const KAFKA_BROKER_POOL_MAX_PER_HOST: usize = 4;

pub fn format_host_port(host: &str, port: u16) -> String {
    let h = host.trim();
    if h.contains(':') && !(h.starts_with('[') && h.ends_with(']')) {
        format!("[{}]:{}", h, port)
    } else {
        format!("{}:{}", h, port)
    }
}

pub(crate) fn is_loopback_host(host: &str) -> bool {
    let h = host.trim().trim_start_matches('[').trim_end_matches(']');
    h == "127.0.0.1" || h == "::1" || h.eq_ignore_ascii_case("localhost")
}

pub(crate) fn parse_host_port_entry(raw: &str, default_port: u16) -> Option<(String, u16)> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(rest) = s.strip_prefix('[') {
        if let Some((host, after)) = rest.split_once(']') {
            let host = host.trim();
            if host.is_empty() {
                return None;
            }
            let port = after
                .strip_prefix(':')
                .and_then(|p| p.trim().parse::<u16>().ok())
                .unwrap_or(default_port);
            return Some((host.to_string(), port));
        }
    }
    // Bare IPv6 literal without brackets (contains multiple colons)
    if s.matches(':').count() > 1 {
        return Some((s.to_string(), default_port));
    }
    if let Some((h, p)) = s.rsplit_once(':') {
        let host = h.trim();
        if host.is_empty() {
            return None;
        }
        let port = p.trim().parse::<u16>().unwrap_or(default_port);
        Some((host.to_string(), port))
    } else {
        Some((s.to_string(), default_port))
    }
}

pub fn parse_kafka_acks(extra: &BTreeMap<String, serde_json::Value>) -> Result<i16> {
    let Some(val) = extra.get("acks") else {
        return Ok(-1);
    };
    if let Some(n) = val.as_i64() {
        return match n {
            -1..=1 => Ok(n as i16),
            other => Err(anyhow!(
                "FATAL_POLICY_ERROR: invalid Kafka acks={} (expected -1, 0, 1, or \"all\")",
                other
            )),
        };
    }
    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Ok(-1);
        }
        return match trimmed.to_ascii_lowercase().as_str() {
            "all" | "-1" => Ok(-1),
            "0" => Ok(0),
            "1" => Ok(1),
            other => Err(anyhow!(
                "FATAL_POLICY_ERROR: invalid Kafka acks=\"{}\" (expected \"all\", \"-1\", \"0\", or \"1\")",
                other
            )),
        };
    }
    Err(anyhow!(
        "FATAL_POLICY_ERROR: invalid Kafka acks value '{}' (expected integer or string)",
        val
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaErrorClass {
    Fatal,
    OffsetOutOfRange,
    RetryableLeaderOrNetwork,
}

pub fn classify_kafka_error(err: &anyhow::Error) -> KafkaErrorClass {
    if err.to_string().contains("FATAL_POLICY_ERROR") {
        return KafkaErrorClass::Fatal;
    }
    if let Some(pe) = err.downcast_ref::<KafkaProtocolError>() {
        return match pe.error_code {
            1 => KafkaErrorClass::OffsetOutOfRange,
            // Authorization / authentication / unsupported codec / invalid topic are non-recoverable
            17 | 29 | 31 | 58 | 76 => KafkaErrorClass::Fatal,
            _ => KafkaErrorClass::RetryableLeaderOrNetwork,
        };
    }
    KafkaErrorClass::RetryableLeaderOrNetwork
}

pub(crate) fn is_retryable_produce_error(err: &anyhow::Error) -> bool {
    if let Some(pe) = err.downcast_ref::<KafkaProtocolError>() {
        // 3=UNKNOWN_TOPIC_OR_PARTITION, 5=LEADER_NOT_AVAILABLE, 6=NOT_LEADER_OR_FOLLOWER, 7=REQUEST_TIMED_OUT
        return matches!(pe.error_code, 3 | 5 | 6 | 7);
    }
    // Network / broken connection errors are retryable with fresh connection & metadata
    !err.to_string().contains("FATAL_POLICY_ERROR")
}
