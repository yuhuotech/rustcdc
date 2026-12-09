use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, HOST};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("hmac key");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && b == b'/');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub fn build_canonical_query(query_params: &[(&str, &str)]) -> String {
    let mut sorted_q: Vec<(String, String)> = query_params
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    sorted_q.sort();
    sorted_q
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect::<Vec<_>>()
        .join("&")
}

/// Builds AWS SigV4 signed headers compatible with Tencent Cloud COS, AWS S3, MinIO, and Aliyun OSS.
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request(
    method: &str,
    host_header: &str,
    path: &str,
    query_params: &[(&str, &str)],
    payload_hash_hex: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    now: DateTime<Utc>,
) -> HeaderMap {
    sign_s3_request_with_token(
        method,
        host_header,
        path,
        query_params,
        payload_hash_hex,
        access_key,
        secret_key,
        None,
        region,
        now,
    )
    .0
}

/// Builds AWS SigV4 signed headers plus the exact `canonical_query` string used in the signature
/// so callers append the identical RFC 3986 `%20`-encoded query directly to the request URL.
/// Supports optional STS temporary `session_token` (`x-amz-security-token`).
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request_with_token(
    method: &str,
    host_header: &str,
    path: &str,
    query_params: &[(&str, &str)],
    payload_hash_hex: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    region: &str,
    now: DateTime<Utc>,
) -> (HeaderMap, String) {
    sign_s3_request_with_extra_headers(
        method,
        host_header,
        path,
        query_params,
        payload_hash_hex,
        access_key,
        secret_key,
        session_token,
        &[],
        region,
        now,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request_with_extra_headers(
    method: &str,
    host_header: &str,
    path: &str,
    query_params: &[(&str, &str)],
    payload_hash_hex: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    extra_headers: &[(&str, &str)],
    region: &str,
    now: DateTime<Utc>,
) -> (HeaderMap, String) {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let host_norm = host_header.trim().to_ascii_lowercase();
    let sec_tok = session_token.map(str::trim).filter(|s| !s.is_empty());

    let canonical_uri = if path.is_empty() {
        "/".to_string()
    } else if path.starts_with('/') {
        uri_encode(path, false)
    } else {
        format!("/{}", uri_encode(path, false))
    };

    let canonical_query = build_canonical_query(query_params);

    let mut hdr_pairs: Vec<(String, String)> = vec![
        ("host".to_string(), host_norm.clone()),
        ("x-amz-content-sha256".to_string(), payload_hash_hex.to_string()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    if let Some(tok) = sec_tok {
        hdr_pairs.push(("x-amz-security-token".to_string(), tok.to_string()));
    }
    for (k, v) in extra_headers {
        let lk = k.trim().to_ascii_lowercase();
        if !lk.is_empty() {
            hdr_pairs.push((lk, v.trim().to_string()));
        }
    }
    hdr_pairs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut canonical_headers = String::new();
    let mut signed_names = Vec::with_capacity(hdr_pairs.len());
    for (k, v) in &hdr_pairs {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_names.push(k.as_str());
    }
    let signed_headers = signed_names.join(";");
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        canonical_uri,
        canonical_query,
        canonical_headers,
        signed_headers,
        payload_hash_hex
    );

    let credential_scope = format!("{}/{}/s3/aws4_request", date_stamp, region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date,
        credential_scope,
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(format!("AWS4{}", secret_key).as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let auth_val = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        access_key, credential_scope, signed_headers, signature
    );

    let mut headers = HeaderMap::new();
    if let Ok(hv) = HeaderValue::from_str(&host_norm) {
        headers.insert(HOST, hv);
    }
    if let Ok(hv) = HeaderValue::from_str(&amz_date) {
        headers.insert(HeaderName::from_static("x-amz-date"), hv);
    }
    if let Ok(hv) = HeaderValue::from_str(payload_hash_hex) {
        headers.insert(HeaderName::from_static("x-amz-content-sha256"), hv);
    }
    if let Some(tok) = sec_tok {
        if let Ok(hv) = HeaderValue::from_str(tok) {
            headers.insert(HeaderName::from_static("x-amz-security-token"), hv);
        }
    }
    for (k, v) in extra_headers {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.trim().to_ascii_lowercase().as_bytes()),
            HeaderValue::from_str(v.trim()),
        ) {
            headers.insert(hn, hv);
        }
    }
    if !access_key.is_empty() && !secret_key.is_empty() {
        if let Ok(hv) = HeaderValue::from_str(&auth_val) {
            headers.insert(AUTHORIZATION, hv);
        }
    }
    (headers, canonical_query)
}

/// Parses `<Contents><Key>...</Key><Size>...</Size></Contents>` and `<NextContinuationToken>` from S3/COS XML.
pub fn parse_list_objects_v2_xml(xml: &str) -> (Vec<(String, u64)>, Option<String>) {
    let mut keys = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Contents>") {
        let after = &rest[start + 10..];
        let Some(end) = after.find("</Contents>") else {
            break;
        };
        let block = &after[..end];
        let key = extract_xml_tag(block, "Key").map(unescape_xml);
        let size = extract_xml_tag(block, "Size")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if let Some(k) = key {
            if !k.ends_with('/') {
                keys.push((k, size));
            }
        }
        rest = &after[end + 11..];
    }
    let is_truncated = extract_xml_tag(xml, "IsTruncated")
        .map(|s| s.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_token = if is_truncated {
        extract_xml_tag(xml, "NextContinuationToken")
            .map(unescape_xml)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    (keys, next_token)
}

fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)?;
    Some(&xml[s..s + e])
}

/// Single-pass XML entity decoder (never double-unescapes sequences like `&amp;lt;`).
pub fn unescape_xml(raw: &str) -> String {
    if !raw.contains('&') {
        return raw.to_string();
    }
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp_idx) = rest.find('&') {
        out.push_str(&rest[..amp_idx]);
        let after_amp = &rest[amp_idx + 1..];
        let decoded = after_amp.find(';').and_then(|semi_idx| {
            let entity = &after_amp[..semi_idx];
            if entity.is_empty() || entity.len() > 12 || entity.contains('&') {
                return None;
            }
            let ch = match entity {
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                "amp" => Some('&'),
                num if num.starts_with("#x") || num.starts_with("#X") => {
                    u32::from_str_radix(&num[2..], 16)
                        .ok()
                        .and_then(char::from_u32)
                }
                num if num.starts_with('#') => {
                    num[1..].parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            }?;
            Some((ch, semi_idx + 1))
        });
        if let Some((ch, consumed)) = decoded {
            out.push(ch);
            rest = &after_amp[consumed..];
        } else {
            out.push('&');
            rest = after_amp;
        }
    }
    out.push_str(rest);
    out
}
