//! Pure-Rust Alibaba Cloud OpenAPI V3 (`ACS3-HMAC-SHA256`) read-only client.
//!
//! Shared by both Alibaba Cloud DataWorks (`dataworks-public`, 2024-05-18) and
//! Alibaba Cloud DTS (`dts`, 2020-01-01).
//! Enforces a strict caller-provided read-only action allowlist before any HTTP call.

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::Duration;

type HmacSha256 = Hmac<Sha256>;

const EMPTY_BODY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// RFC 3986 percent-encoding required by Alibaba Cloud V3 signature spec:
/// unreserved chars `A-Z`, `a-z`, `0-9`, `-`, `_`, `.`, `~` stay unencoded;
/// space MUST be `%20` (never `+`).
pub fn percent_encode_rfc3986(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for b in input.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*b as char);
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{:02X}", b));
            }
        }
    }
    out
}

pub fn build_canonical_query_string(params: &[(String, String)]) -> String {
    let mut pairs: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (percent_encode_rfc3986(k), percent_encode_rfc3986(v)))
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    pairs
        .into_iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&")
}

/// Builds all signed HTTP headers for an Alibaba Cloud ACS3 GET request.
pub fn build_acs3_signed_headers(
    host: &str,
    action: &str,
    version: &str,
    access_key_id: &str,
    access_key_secret: &str,
    security_token: Option<&str>,
    query_params: &[(String, String)],
    x_acs_date: &str,
    nonce: &str,
) -> Result<(BTreeMap<String, String>, String)> {
    let canonical_query = build_canonical_query_string(query_params);

    let mut headers_to_sign: BTreeMap<String, String> = BTreeMap::new();
    headers_to_sign.insert("host".to_string(), host.trim().to_string());
    headers_to_sign.insert("x-acs-action".to_string(), action.trim().to_string());
    headers_to_sign.insert(
        "x-acs-content-sha256".to_string(),
        EMPTY_BODY_SHA256.to_string(),
    );
    headers_to_sign.insert("x-acs-date".to_string(), x_acs_date.to_string());
    headers_to_sign.insert("x-acs-signature-nonce".to_string(), nonce.to_string());
    headers_to_sign.insert("x-acs-version".to_string(), version.trim().to_string());
    if let Some(tok) = security_token.map(str::trim).filter(|s| !s.is_empty()) {
        headers_to_sign.insert("x-acs-security-token".to_string(), tok.to_string());
    }

    let mut canonical_headers = String::new();
    let mut signed_header_names = Vec::with_capacity(headers_to_sign.len());
    for (k, v) in &headers_to_sign {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v.trim());
        canonical_headers.push('\n');
        signed_header_names.push(k.as_str());
    }
    let signed_headers = signed_header_names.join(";");

    let canonical_request = format!(
        "GET\n/\n{}\n{}\n{}\n{}",
        canonical_query, canonical_headers, signed_headers, EMPTY_BODY_SHA256
    );
    let hashed_canonical_req = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!("ACS3-HMAC-SHA256\n{}", hashed_canonical_req);

    let mut mac = HmacSha256::new_from_slice(access_key_secret.as_bytes())
        .map_err(|e| anyhow!("HMAC init failed: {}", e))?;
    mac.update(string_to_sign.as_bytes());
    let signature = hex::encode(mac.finalize().into_bytes());

    let authorization = format!(
        "ACS3-HMAC-SHA256 Credential={},SignedHeaders={},Signature={}",
        access_key_id.trim(),
        signed_headers,
        signature
    );

    let mut final_headers = headers_to_sign;
    final_headers.insert("authorization".to_string(), authorization);
    Ok((final_headers, canonical_query))
}

/// Normalizes a custom endpoint override (strips optional `https://` / `http://` and trailing `/`).
pub fn normalize_host(endpoint: Option<&str>, default_host: &str) -> (String, &'static str) {
    let raw = endpoint.map(str::trim).filter(|s| !s.is_empty());
    match raw {
        Some(ep) => {
            if let Some(rest) = ep.strip_prefix("http://") {
                (rest.trim_end_matches('/').to_string(), "http")
            } else if let Some(rest) = ep.strip_prefix("https://") {
                (rest.trim_end_matches('/').to_string(), "https")
            } else {
                (ep.trim_end_matches('/').to_string(), "https")
            }
        }
        None => (default_host.to_string(), "https"),
    }
}

pub struct AliyunAcs3Client {
    http: reqwest::Client,
    host: String,
    scheme: &'static str,
    version: String,
    access_key_id: String,
    access_key_secret: String,
    security_token: Option<String>,
    allowed_actions: &'static [&'static str],
}

impl AliyunAcs3Client {
    pub fn new(
        host: String,
        scheme: &'static str,
        version: &str,
        access_key_id: &str,
        access_key_secret: &str,
        security_token: Option<&str>,
        allowed_actions: &'static [&'static str],
    ) -> Result<Self> {
        let ak = access_key_id.trim();
        let sk = access_key_secret.trim();
        if ak.is_empty() || sk.is_empty() {
            return Err(anyhow!(
                "请填写完整的阿里云 AccessKeyId 和 AccessKeySecret"
            ));
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .context("初始化阿里云 HTTP 客户端失败")?;

        Ok(Self {
            http,
            host,
            scheme,
            version: version.to_string(),
            access_key_id: ak.to_string(),
            access_key_secret: sk.to_string(),
            security_token: security_token
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
            allowed_actions,
        })
    }

    pub async fn call_readonly(
        &self,
        action: &str,
        query_params: &[(String, String)],
    ) -> Result<Value> {
        if !self.allowed_actions.contains(&action) {
            return Err(anyhow!(
                "安全拦截：阿里云迁移助手严格限制只读接口，拒绝调用 '{}'",
                action
            ));
        }

        let x_acs_date = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let (signed_map, canonical_query) = build_acs3_signed_headers(
            &self.host,
            action,
            &self.version,
            &self.access_key_id,
            &self.access_key_secret,
            self.security_token.as_deref(),
            query_params,
            &x_acs_date,
            &nonce,
        )?;

        let url = if canonical_query.is_empty() {
            format!("{}://{}/", self.scheme, self.host)
        } else {
            format!("{}://{}/?{}", self.scheme, self.host, canonical_query)
        };

        let mut req_headers = HeaderMap::new();
        for (k, v) in &signed_map {
            if k == "host" {
                continue;
            }
            let hname = HeaderName::from_bytes(k.as_bytes())
                .with_context(|| format!("invalid header name '{}'", k))?;
            let hval = HeaderValue::from_str(v)
                .with_context(|| format!("invalid header value for '{}'", k))?;
            req_headers.insert(hname, hval);
        }
        req_headers.insert("accept", HeaderValue::from_static("application/json"));

        let resp = self
            .http
            .get(&url)
            .headers(req_headers)
            .send()
            .await
            .with_context(|| format!("调用阿里云接口 {} ({}) 网络失败", action, self.host))?;

        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        let body_json: Value = serde_json::from_str(&body_text).unwrap_or_else(|_| {
            json!({
                "Code": format!("HTTP_{}", status.as_u16()),
                "Message": body_text.chars().take(400).collect::<String>(),
            })
        });

        let err_code = body_json
            .get("Code")
            .or_else(|| body_json.get("ErrCode"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("200") && !s.eq_ignore_ascii_case("0"));
        let success_false = body_json
            .get("Success")
            .and_then(|v| v.as_bool())
            .is_some_and(|ok| !ok);

        if !status.is_success() || err_code.is_some() || success_false {
            let code = err_code.unwrap_or("AliyunApiError");
            let msg = body_json
                .get("Message")
                .or_else(|| body_json.get("ErrMessage"))
                .or_else(|| body_json.get("ErrorMessage"))
                .and_then(|v| v.as_str())
                .unwrap_or("未知错误");
            let req_id = body_json
                .get("RequestId")
                .and_then(|v| v.as_str())
                .unwrap_or("-");
            return Err(anyhow!(
                "阿里云 {} 调用失败 [{}]: {} (HTTP {}, RequestId: {})",
                action,
                code,
                msg,
                status.as_u16(),
                req_id
            ));
        }

        Ok(body_json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3986_encoding_matches_aliyun_v3_rules() {
        assert_eq!(percent_encode_rfc3986("abc-_.~123"), "abc-_.~123");
        assert_eq!(percent_encode_rfc3986("a b/c+d*e"), "a%20b%2Fc%2Bd%2Ae");
        assert_eq!(percent_encode_rfc3986("订单同步"), "%E8%AE%A2%E5%8D%95%E5%90%8C%E6%AD%A5");
    }

    #[test]
    fn acs3_signature_is_deterministic_and_well_formed() {
        let (headers, qs) = build_acs3_signed_headers(
            "dataworks.cn-hangzhou.aliyuncs.com",
            "ListProjects",
            "2024-05-18",
            "LTAI5tTestAccessKey",
            "TestSecretKey123456",
            None,
            &[
                ("PageSize".into(), "20".into()),
                ("PageNumber".into(), "1".into()),
            ],
            "2026-12-10T00:00:00Z",
            "fixednonce123456",
        )
        .unwrap();
        assert_eq!(qs, "PageNumber=1&PageSize=20");
        let auth = headers.get("authorization").unwrap();
        assert!(auth.starts_with(
            "ACS3-HMAC-SHA256 Credential=LTAI5tTestAccessKey,SignedHeaders=host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version,Signature="
        ));
        let sig = auth.rsplit("Signature=").next().unwrap();
        assert_eq!(sig.len(), 64);
        assert!(sig.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[tokio::test]
    async fn readonly_allowlist_blocks_mutation_actions() {
        let client = AliyunAcs3Client::new(
            "dts.cn-hangzhou.aliyuncs.com".into(),
            "https",
            "2020-01-01",
            "LTAI_TEST",
            "SECRET_TEST",
            None,
            &["DescribeDtsJobs", "DescribeDtsJobDetail"],
        )
        .unwrap();
        let err = client
            .call_readonly("DeleteDtsJob", &[])
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("安全拦截"));
    }
}
