use anyhow::{anyhow, Context, Result};
use url::Url;

pub(super) fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

fn sanitize_label_chars(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push_str("xsync");
    }
    out
}

fn label_hash_suffix(full_unsanitized: &str) -> String {
    let full_hex = rustcdc_protocol::body_sha256_hex(full_unsanitized.as_bytes());
    format!("_{}", &full_hex[..16])
}

/// Sanitizes a Doris Stream Load label to `[A-Za-z0-9_-]` and caps length to `max_len` bytes (<= 128).
/// When truncation is required, appends a deterministic `_<16-hex-sha256>` suffix computed over
/// the full unsanitized input so distinct long labels never collide.
pub fn sanitize_doris_label_with_max(raw: &str, max_len: usize) -> String {
    let cap = max_len.clamp(1, 128);
    let sanitized = sanitize_label_chars(raw);
    if sanitized.len() <= cap {
        return sanitized;
    }
    let hash_suffix = label_hash_suffix(raw);
    if cap > hash_suffix.len() {
        let prefix_len = cap - hash_suffix.len();
        format!("{}{}", &sanitized[..prefix_len], hash_suffix)
    } else {
        sanitized[..cap].to_string()
    }
}

pub fn sanitize_doris_label(raw: &str) -> String {
    sanitize_doris_label_with_max(raw, 128)
}

/// Derives a retry label `{base}_r{rev}` guaranteed to satisfy Doris 128-byte limit and charset.
/// When truncation is required, preserves uniqueness via a deterministic hash over `base_label`.
pub fn build_retry_label(base_label: &str, rev: u32) -> String {
    if rev == 0 {
        return sanitize_doris_label(base_label);
    }
    let suffix = format!("_r{}", rev);
    let max_prefix = 128usize.saturating_sub(suffix.len());
    let prefix = sanitize_doris_label_with_max(base_label, max_prefix);
    format!("{}{}", prefix, suffix)
}

/// Derives a dedicated probe-only label (<= 128 chars) for the empty FE 307 redirect probe so
/// non-redirecting direct BE/proxy endpoints never consume the real business batch label.
/// When truncation is required, preserves uniqueness via a deterministic hash over `business_label`.
pub(super) fn build_probe_label(business_label: &str) -> String {
    const SUFFIX: &str = "_probe";
    const MAX_LEN: usize = 128;
    let max_prefix = MAX_LEN - SUFFIX.len();
    let prefix = sanitize_doris_label_with_max(business_label, max_prefix);
    format!("{}{}", prefix, SUFFIX)
}

pub(super) fn format_host_for_url(host: &str) -> String {
    let trimmed = host.trim();
    if trimmed.contains(':') && !trimmed.starts_with('[') {
        format!("[{}]", trimmed)
    } else {
        trimmed.to_string()
    }
}

pub(super) fn is_loopback_host(host: &str) -> bool {
    let h = host.trim();
    h.eq_ignore_ascii_case("localhost")
        || h == "127.0.0.1"
        || h == "::1"
        || h == "[::1]"
        || h == "0.0.0.0"
}

/// Rewrites Doris FE 307 redirect `Location` (and `ErrorURL`) when BE advertises loopback
/// (`127.0.0.1` / `localhost`) or when an explicit redirect host override is configured.
pub fn rewrite_be_url(
    raw_url: &str,
    fe_host: &str,
    override_host: Option<&str>,
) -> Result<String> {
    rewrite_be_url_with_base(raw_url, None, fe_host, override_host)
}

/// Splits an optional redirect host override into `(host_without_brackets, optional_port)`
/// safely handling `host`, `host:port`, `[ipv6]`, `[ipv6]:port`, and bare IPv6 (`fd00::1`).
fn parse_override_host_and_port(ov: &str) -> (&str, Option<u16>) {
    let trimmed = ov.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some((h, tail)) = rest.split_once(']') {
            let port = tail
                .strip_prefix(':')
                .and_then(|ps| ps.parse::<u16>().ok());
            return (h, port);
        }
    }
    if let Some((h, p_str)) = trimmed.rsplit_once(':') {
        if !h.is_empty() && !h.contains(':') {
            if let Ok(port) = p_str.parse::<u16>() {
                return (h, Some(port));
            }
        }
    }
    (trimmed, None)
}

/// Variant of `rewrite_be_url` that resolves relative `Location` headers against `fe_base_url`
/// before applying loopback / host-override rewriting.
pub fn rewrite_be_url_with_base(
    raw_url: &str,
    fe_base_url: Option<&str>,
    fe_host: &str,
    override_host: Option<&str>,
) -> Result<String> {
    let mut parsed = match Url::parse(raw_url) {
        Ok(u) => u,
        Err(first_err) => {
            if let Some(base) = fe_base_url {
                let base_parsed =
                    Url::parse(base).with_context(|| format!("invalid FE base url: {}", base))?;
                base_parsed
                    .join(raw_url)
                    .with_context(|| format!("invalid relative BE url '{}' against '{}'", raw_url, base))?
            } else {
                return Err(first_err).with_context(|| format!("invalid BE url: {}", raw_url));
            }
        }
    };
    if let Some(ov) = override_host.map(str::trim).filter(|s| !s.is_empty()) {
        let (host, port_opt) = parse_override_host_and_port(ov);
        parsed
            .set_host(Some(&format_host_for_url(host)))
            .map_err(|e| anyhow!("failed to set override host {}: {}", ov, e))?;
        if let Some(port) = port_opt {
            parsed
                .set_port(Some(port))
                .map_err(|_| anyhow!("failed to set override port {}", port))?;
        }
        return Ok(parsed.to_string());
    }
    let is_loopback = parsed.host_str().map(is_loopback_host).unwrap_or(false);
    let fe_is_loopback = is_loopback_host(fe_host);
    if is_loopback && !fe_is_loopback {
        let host_fmt = format_host_for_url(fe_host);
        parsed
            .set_host(Some(&host_fmt))
            .map_err(|e| anyhow!("failed to rewrite loopback BE host to {}: {}", fe_host, e))?;
    }
    Ok(parsed.to_string())
}

fn is_link_local_or_metadata_host(host: &str) -> bool {
    let trimmed = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');
    if let Ok(ip) = trimmed.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => {
                let oct = v4.octets();
                v4.is_link_local()
                    || v4.is_unspecified()
                    || (oct[0] == 100 && oct[1] == 100 && oct[2] == 100 && oct[3] == 200)
            }
            std::net::IpAddr::V6(v6) => {
                let seg0 = v6.segments()[0];
                let aws_imds_v6 = std::net::Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
                v6.is_unspecified()
                    || (seg0 & 0xffc0) == 0xfe80
                    || v6 == aws_imds_v6
                    || v6.to_ipv4_mapped().is_some_and(|v4| {
                        let oct = v4.octets();
                        v4.is_link_local()
                            || v4.is_unspecified()
                            || (oct[0] == 100 && oct[1] == 100 && oct[2] == 100 && oct[3] == 200)
                    })
            }
        };
    }
    trimmed.eq_ignore_ascii_case("metadata.google.internal")
        || trimmed.eq_ignore_ascii_case("metadata")
}

/// Validates a rewritten Doris redirect / `ErrorURL` destination before sending requests:
/// - Restricts scheme strictly to `http` / `https`
/// - Blocks `https` -> `http` credential downgrade when `verify_ssl == true`
/// - Strips any embedded `user:pass@` authority from the redirect URL
/// - Blocks link-local / cloud metadata endpoints (`169.254.0.0/16`, `fe80::/10`,
///   `fd00:ec2::254`, `100.100.100.200`, `0.0.0.0`, `::`, `metadata.google.internal`)
///   unless explicitly configured as FE/override host
pub fn validate_doris_redirect_url(
    target_url: &str,
    fe_scheme: &str,
    verify_ssl: bool,
    fe_host: &str,
    override_host: Option<&str>,
) -> Result<String> {
    let mut parsed = Url::parse(target_url).with_context(|| {
        format!(
            "invalid Doris redirect url: {}",
            redact_url_credentials(target_url)
        )
    })?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(anyhow!(
            "Doris redirect rejected unsupported scheme '{}': {}",
            scheme,
            redact_url_credentials(target_url)
        ));
    }
    if fe_scheme.eq_ignore_ascii_case("https") && verify_ssl && scheme != "https" {
        return Err(anyhow!(
            "Doris redirect rejected HTTPS->HTTP downgrade under verify_ssl=true: {}",
            redact_url_credentials(target_url)
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow!("Doris redirect URL missing host"))?;
    let norm_host = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');
    let matches_configured = norm_host.eq_ignore_ascii_case(
        fe_host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .trim_end_matches('.'),
    ) || override_host
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_some_and(|ov| {
            let (ov_h, _) = parse_override_host_and_port(ov);
            norm_host.eq_ignore_ascii_case(ov_h.trim_end_matches('.'))
        });
    if !matches_configured && is_link_local_or_metadata_host(host) {
        return Err(anyhow!(
            "Doris redirect rejected link-local/metadata host '{}'",
            host
        ));
    }
    Ok(parsed.to_string())
}

pub fn redact_url_credentials(raw_url: &str) -> String {
    match Url::parse(raw_url) {
        Ok(mut u) => {
            if !u.username().is_empty() || u.password().is_some() {
                let _ = u.set_username("***");
                let _ = u.set_password(None);
            }
            u.to_string()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}
