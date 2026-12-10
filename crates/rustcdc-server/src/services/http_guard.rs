use anyhow::{anyhow, Result};
use reqwest::{redirect::Policy, Client, Url};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Semaphore;

const MAX_CONCURRENT_OUTBOUND_NOTIFICATIONS: usize = 32;

static SHARED_HTTP_CLIENT: OnceLock<Client> = OnceLock::new();
static NOTIFY_SEMAPHORE: OnceLock<Arc<Semaphore>> = OnceLock::new();

/// Shared outbound HTTP client with redirects disabled and sensible timeouts.
pub fn shared_http_client() -> &'static Client {
    SHARED_HTTP_CLIENT.get_or_init(|| {
        Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .pool_max_idle_per_host(16)
            .build()
            .expect("failed to build shared reqwest client")
    })
}

/// Shared concurrency limiter for asynchronous outbound alert & webhook deliveries.
pub fn notify_semaphore() -> &'static Arc<Semaphore> {
    NOTIFY_SEMAPHORE.get_or_init(|| Arc::new(Semaphore::new(MAX_CONCURRENT_OUTBOUND_NOTIFICATIONS)))
}

pub fn allow_private_webhooks() -> bool {
    std::env::var("RUSTCDC_ALLOW_PRIVATE_WEBHOOKS")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

fn is_forbidden_ipv4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_multicast()
        || v4.is_unspecified()
        || v4.is_broadcast()
        // 0.0.0.0/8 ("this network")
        || o[0] == 0
        // 100.64.0.0/10 (CGNAT / Alibaba Cloud metadata 100.100.100.200)
        || (o[0] == 100 && (o[1] & 0xC0) == 64)
        // 192.0.0.0/24 (IETF protocol assignments)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        // 198.18.0.0/15 (benchmarking)
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        // 240.0.0.0/4 (reserved / future use)
        || o[0] >= 240
}

fn is_forbidden_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(v4) = v6.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    if let Some(v4) = v6.to_ipv4() {
        return is_forbidden_ipv4(v4);
    }
    let seg0 = v6.segments()[0];
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        // fc00::/7 unique local addresses
        || (seg0 & 0xfe00) == 0xfc00
        // fe80::/10 link-local unicast
        || (seg0 & 0xffc0) == 0xfe80
        // fec0::/10 deprecated site-local
        || (seg0 & 0xffc0) == 0xfec0
}

/// Validates URL syntax, scheme (`http`/`https`), and rejects obvious localhost/private IP literals
/// without performing network DNS resolution (suitable for CRUD config validation).
pub fn validate_url_syntax_and_literal_host(raw_url: &str) -> Result<Url> {
    let trimmed = raw_url.trim();
    let url = Url::parse(trimmed).map_err(|e| anyhow!("无效的 URL '{}': {}", trimmed, e))?;
    match url.scheme() {
        "http" | "https" => {}
        other => {
            return Err(anyhow!(
                "不允许使用 URL 协议 '{}'，仅支持 http 或 https",
                other
            ));
        }
    }
    let host_str = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| anyhow!("URL 缺少主机地址"))?;

    if allow_private_webhooks() {
        return Ok(url);
    }

    let lower = host_str.trim_end_matches('.').to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower == "localhost.localdomain"
        || lower == "metadata.google.internal"
    {
        return Err(anyhow!(
            "出于 SSRF 安全限制，禁止访问本地或云元数据主机 '{}'",
            host_str
        ));
    }

    // Check IPv4/IPv6 literal directly
    let stripped = host_str.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = stripped.parse::<IpAddr>() {
        if is_forbidden_ip(ip) {
            return Err(anyhow!(
                "出于 SSRF 安全限制，禁止访问回环/内网/链路本地地址 '{}'",
                ip
            ));
        }
    }

    Ok(url)
}

/// Validates an outbound HTTP(S) URL including DNS resolution via `tokio::net::lookup_host`.
/// Rejects loopback, private, link-local, multicast, and unspecified IPs unless
/// `RUSTCDC_ALLOW_PRIVATE_WEBHOOKS=1` is explicitly enabled.
pub async fn validate_outbound_url(raw_url: &str) -> Result<Url> {
    let url = validate_url_syntax_and_literal_host(raw_url)?;
    if allow_private_webhooks() {
        return Ok(url);
    }
    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("URL 缺少主机地址"))?;
    let port = url.port_or_known_default().unwrap_or(80);
    validate_outbound_host_port(host, port).await?;
    Ok(url)
}

/// Validates an arbitrary outbound TCP host/port (e.g. SMTP relay) against private/loopback SSRF.
pub async fn validate_outbound_host_port(host: &str, port: u16) -> Result<()> {
    if allow_private_webhooks() {
        return Ok(());
    }
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.is_empty() {
        return Err(anyhow!("主机地址不能为空"));
    }
    let lower = trimmed.trim_end_matches('.').to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower == "localhost.localdomain"
        || lower == "metadata.google.internal"
    {
        return Err(anyhow!("出于 SSRF 安全限制，禁止访问本地主机 '{}'", host));
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        if is_forbidden_ip(ip) {
            return Err(anyhow!(
                "出于 SSRF 安全限制，禁止访问回环/内网/链路本地地址 '{}'",
                ip
            ));
        }
        return Ok(());
    }

    let addrs: Vec<_> = tokio::net::lookup_host((trimmed, port))
        .await
        .map_err(|e| anyhow!("DNS 解析主机 '{}' 失败: {}", host, e))?
        .collect();
    if addrs.is_empty() {
        return Err(anyhow!("DNS 未返回主机 '{}' 的有效 IP 地址", host));
    }
    for addr in addrs {
        if is_forbidden_ip(addr.ip()) {
            return Err(anyhow!(
                "出于 SSRF 安全限制，主机 '{}' 解析到受限地址 {}",
                host,
                addr.ip()
            ));
        }
    }
    Ok(())
}

/// Sanitizes and truncates an upstream HTTP error response body for safe logging/reporting.
pub fn sanitize_upstream_body(raw: &str, max_chars: usize) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c == '\r' || c == '\n' || c == '\t' {
                ' '
            } else if c.is_control() {
                '?'
            } else {
                c
            }
        })
        .take(max_chars)
        .collect();
    let trimmed = cleaned.trim();
    if raw.chars().count() > max_chars {
        format!("{}...(已截断)", trimmed)
    } else {
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_private_loopback_link_local_and_non_http_schemes() {
        assert!(validate_url_syntax_and_literal_host("file:///etc/passwd").is_err());
        assert!(validate_url_syntax_and_literal_host("ftp://example.com/a").is_err());
        assert!(validate_url_syntax_and_literal_host("http://127.0.0.1:8080/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://localhost:8080/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://169.254.169.254/latest/meta-data/").is_err());
        assert!(validate_url_syntax_and_literal_host("http://10.0.0.5/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://172.16.1.2/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://192.168.1.1/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://100.100.100.200/latest").is_err());
        assert!(validate_url_syntax_and_literal_host("http://[::1]:8080/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://[fe80::1]/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("http://[::ffff:127.0.0.1]/hook").is_err());
        assert!(validate_url_syntax_and_literal_host("https://8.8.8.8/hook").is_ok());
        assert!(validate_url_syntax_and_literal_host("https://hooks.example.com/abc").is_ok());
    }

    #[test]
    fn sanitizes_and_truncates_upstream_body() {
        let s = sanitize_upstream_body("line1\r\nline2\x00secret", 10);
        assert!(s.ends_with("...(已截断)"));
        assert!(!s.contains('\n'));
        assert!(!s.contains('\0'));
    }
}
