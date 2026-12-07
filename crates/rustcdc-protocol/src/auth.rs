use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;

pub const HEADER_NODE_KEY: &str = "X-RustCDC-Node-Key";
pub const HEADER_TIMESTAMP: &str = "X-RustCDC-Timestamp";
pub const HEADER_NONCE: &str = "X-RustCDC-Nonce";
pub const HEADER_SIGNATURE: &str = "X-RustCDC-Signature";

/// Default maximum allowed clock skew in seconds (5 minutes window for production robustness).
pub const DEFAULT_MAX_CLOCK_SKEW_SECS: i64 = 300;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("timestamp skew exceeds allowed window: diff={0}s")]
    TimestampSkew(u64),
    #[error("invalid signature format")]
    InvalidSignatureFormat,
    #[error("signature mismatch")]
    SignatureMismatch,
    #[error("empty nonce")]
    EmptyNonce,
    #[error("empty secret")]
    EmptySecret,
    #[error("invalid max skew window")]
    InvalidSkewWindow,
}

pub fn body_sha256_hex(body: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(body);
    hex::encode(hasher.finalize())
}

pub fn build_canonical_string(
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body: &[u8],
) -> String {
    let body_hash = body_sha256_hex(body);
    format!(
        "{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        path,
        timestamp,
        nonce,
        body_hash
    )
}

pub fn sign_request(
    secret: &str,
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body: &[u8],
) -> String {
    let canonical = build_canonical_string(method, path, timestamp, nonce, body);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .expect("HMAC-SHA256 accepts keys of any length");
    mac.update(canonical.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[allow(clippy::too_many_arguments)]
pub fn verify_request(
    secret: &str,
    method: &str,
    path: &str,
    timestamp: i64,
    nonce: &str,
    body: &[u8],
    provided_signature_hex: &str,
    now_ts: i64,
    max_skew_secs: i64,
) -> Result<(), AuthError> {
    if secret.is_empty() {
        return Err(AuthError::EmptySecret);
    }
    if max_skew_secs < 0 {
        return Err(AuthError::InvalidSkewWindow);
    }
    if nonce.trim().is_empty() {
        return Err(AuthError::EmptyNonce);
    }
    let diff = now_ts.abs_diff(timestamp);
    if diff > max_skew_secs as u64 {
        return Err(AuthError::TimestampSkew(diff));
    }
    let provided_bytes =
        hex::decode(provided_signature_hex.trim()).map_err(|_| AuthError::InvalidSignatureFormat)?;
    let canonical = build_canonical_string(method, path, timestamp, nonce, body);
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .expect("HMAC-SHA256 accepts keys of any length");
    mac.update(canonical.as_bytes());
    mac.verify_slice(&provided_bytes)
        .map_err(|_| AuthError::SignatureMismatch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_and_verify_roundtrip() {
        let secret = "super-secret-node-key";
        let ts = 1_765_000_000;
        let nonce = "nonce-123456";
        let body = br#"{"status":"online","used_slots":2}"#;
        let sig = sign_request(secret, "POST", "/api/v1/agent/heartbeat", ts, nonce, body);
        assert_eq!(sig.len(), 64);

        verify_request(
            secret,
            "post",
            "/api/v1/agent/heartbeat",
            ts,
            nonce,
            body,
            &sig,
            ts + 10,
            DEFAULT_MAX_CLOCK_SKEW_SECS,
        )
        .expect("valid signature must verify");
    }

    #[test]
    fn rejects_tampered_body_or_expired_timestamp() {
        let secret = "s3cr3t";
        let ts = 1_765_000_000;
        let nonce = "abc";
        let sig = sign_request(secret, "POST", "/path", ts, nonce, b"hello");

        let err = verify_request(secret, "POST", "/path", ts, nonce, b"hello!", &sig, ts, 60)
            .unwrap_err();
        assert_eq!(err, AuthError::SignatureMismatch);

        let err = verify_request(secret, "POST", "/path", ts, nonce, b"hello", &sig, ts + 61, 60)
            .unwrap_err();
        assert_eq!(err, AuthError::TimestampSkew(61));

        let err = verify_request(secret, "POST", "/path", ts, "   ", b"hello", &sig, ts, 60)
            .unwrap_err();
        assert_eq!(err, AuthError::EmptyNonce);

        // Overflow edge case: i64::MIN / extreme timestamp must never panic or bypass skew check
        let err = verify_request(secret, "POST", "/path", i64::MIN, nonce, b"hello", &sig, ts, 60)
            .unwrap_err();
        assert!(matches!(err, AuthError::TimestampSkew(_)));

        let err = verify_request("", "POST", "/path", ts, nonce, b"hello", &sig, ts, 60)
            .unwrap_err();
        assert_eq!(err, AuthError::EmptySecret);

        let err = verify_request(secret, "POST", "/path", ts, nonce, b"hello", &sig, ts, -1)
            .unwrap_err();
        assert_eq!(err, AuthError::InvalidSkewWindow);
    }
}
