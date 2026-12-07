use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Nonce,
};
use anyhow::{anyhow, Context, Result};
use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::Utc;
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const ENC_PREFIX: &str = "v1:";

#[derive(Clone)]
pub struct CryptoService {
    aes_key: Zeroizing<[u8; 32]>,
    jwt_secret: Zeroizing<Vec<u8>>,
    pub access_token_ttl_secs: i64,
    pub refresh_token_ttl_secs: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessTokenClaims {
    pub sub: i64,
    pub username: String,
    pub is_super_admin: bool,
    pub iat: i64,
    pub exp: i64,
}

impl CryptoService {
    pub fn from_master_key(master_key: &str) -> Self {
        let mut aes_hasher = Sha256::new();
        aes_hasher.update(b"rustcdc-aes-256-gcm-v1:");
        aes_hasher.update(master_key.as_bytes());
        let aes_bytes: [u8; 32] = aes_hasher.finalize().into();

        let mut jwt_hasher = Sha256::new();
        jwt_hasher.update(b"rustcdc-jwt-hs256-v1:");
        jwt_hasher.update(master_key.as_bytes());
        let jwt_bytes = jwt_hasher.finalize().to_vec();

        Self {
            aes_key: Zeroizing::new(aes_bytes),
            jwt_secret: Zeroizing::new(jwt_bytes),
            access_token_ttl_secs: 60 * 60 * 2,       // 2 hours
            refresh_token_ttl_secs: 60 * 60 * 24 * 14, // 14 days
        }
    }

    pub fn hash_password(&self, password: &str) -> Result<String> {
        let mut salt_bytes = [0u8; 16];
        rand::thread_rng().fill_bytes(&mut salt_bytes);
        let salt = SaltString::encode_b64(&salt_bytes)
            .map_err(|e| anyhow!("failed to encode salt: {}", e))?;
        let hash = Argon2::default()
            .hash_password(password.as_bytes(), &salt)
            .map_err(|e| anyhow!("argon2 hash failed: {}", e))?
            .to_string();
        Ok(hash)
    }

    pub fn verify_password(&self, password: &str, hash: &str) -> bool {
        let Ok(parsed) = PasswordHash::new(hash) else {
            return false;
        };
        Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok()
    }

    pub fn encrypt_secret(&self, plaintext: &str) -> Result<String> {
        if plaintext.is_empty() {
            return Ok(String::new());
        }
        let cipher = Aes256Gcm::new_from_slice(&*self.aes_key)
            .map_err(|e| anyhow!("aes key init failed: {}", e))?;
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ct = cipher
            .encrypt(nonce, plaintext.as_bytes())
            .map_err(|e| anyhow!("aes encrypt failed: {}", e))?;
        let mut combined = Vec::with_capacity(12 + ct.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&ct);
        Ok(format!("{}{}", ENC_PREFIX, B64.encode(combined)))
    }

    pub fn decrypt_secret(&self, ciphertext: &str) -> Result<String> {
        if ciphertext.is_empty() {
            return Ok(String::new());
        }
        let Some(encoded) = ciphertext.strip_prefix(ENC_PREFIX) else {
            return Err(anyhow!("invalid encrypted secret format"));
        };
        let combined = B64
            .decode(encoded)
            .context("invalid base64 in encrypted secret")?;
        if combined.len() < 13 {
            return Err(anyhow!("encrypted secret payload too short"));
        }
        let (nonce_bytes, ct) = combined.split_at(12);
        let cipher = Aes256Gcm::new_from_slice(&*self.aes_key)
            .map_err(|e| anyhow!("aes key init failed: {}", e))?;
        let pt = cipher
            .decrypt(Nonce::from_slice(nonce_bytes), ct)
            .map_err(|_| anyhow!("secret decryption failed (master key mismatch or corrupted ciphertext)"))?;
        String::from_utf8(pt).context("decrypted secret is not valid UTF-8")
    }

    pub fn issue_access_token(&self, user_id: i64, username: &str, is_super_admin: bool) -> Result<String> {
        let now = Utc::now().timestamp();
        let claims = AccessTokenClaims {
            sub: user_id,
            username: username.to_string(),
            is_super_admin,
            iat: now,
            exp: now + self.access_token_ttl_secs,
        };
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(&self.jwt_secret),
        )
        .context("failed to sign JWT")
    }

    pub fn verify_access_token(&self, token: &str) -> Result<AccessTokenClaims> {
        let data = decode::<AccessTokenClaims>(
            token,
            &DecodingKey::from_secret(&self.jwt_secret),
            &Validation::default(),
        )
        .context("invalid or expired access token")?;
        Ok(data.claims)
    }

    pub fn generate_random_token(prefix: &str, byte_len: usize) -> String {
        let mut bytes = vec![0u8; byte_len];
        rand::thread_rng().fill_bytes(&mut bytes);
        format!("{}{}", prefix, hex::encode(bytes))
    }

    pub fn sha256_hex(input: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(input.as_bytes());
        hex::encode(hasher.finalize())
    }
}

pub const REDACTED_MASK: &str = "********";

pub fn is_sensitive_key(key: &str) -> bool {
    let lk = key.to_ascii_lowercase();
    lk.contains("password")
        || lk.contains("secret")
        || lk.contains("token")
        || lk.contains("api_key")
        || lk.contains("private_key")
        || lk.contains("access_key_secret")
        || lk.contains("webhook")
        || lk.contains("smtp_pass")
}

pub fn redact_uri_creds(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(pos) = rest.find("://") {
        let after = pos + 3;
        out.push_str(&rest[..after]);
        let tail = &rest[after..];
        let auth_end = tail.find('/').unwrap_or(tail.len());
        let auth = &tail[..auth_end];
        if let Some(at) = auth.rfind('@') {
            let userinfo = &auth[..at];
            if let Some(colon) = userinfo.find(':') {
                out.push_str(&userinfo[..=colon]);
                out.push_str(REDACTED_MASK);
                out.push_str(&auth[at..]);
            } else {
                out.push_str(auth);
            }
        } else {
            out.push_str(auth);
        }
        rest = &tail[auth_end..];
    }
    out.push_str(rest);
    out
}

pub fn mask_json_secrets(val: &serde_json::Value) -> serde_json::Value {
    mask_json_inner(val, false)
}

fn mask_json_inner(val: &serde_json::Value, force: bool) -> serde_json::Value {
    match val {
        serde_json::Value::String(s) => {
            if force && !s.is_empty() {
                serde_json::Value::String(REDACTED_MASK.to_string())
            } else {
                serde_json::Value::String(redact_uri_creds(s))
            }
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(|v| mask_json_inner(v, force)).collect())
        }
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let child_force = force || is_sensitive_key(k);
                out.insert(k.clone(), mask_json_inner(v, child_force));
            }
            serde_json::Value::Object(out)
        }
        other => other.clone(),
    }
}

/// Preserves existing encrypted/secret JSON values when user sends back masked placeholders on update.
pub fn merge_masked_json_secrets(
    incoming: &serde_json::Value,
    existing: &serde_json::Value,
) -> serde_json::Value {
    match (incoming, existing) {
        (serde_json::Value::Object(inc_map), serde_json::Value::Object(ext_map)) => {
            let mut out = serde_json::Map::new();
            for (k, v) in inc_map {
                if let Some(ext_v) = ext_map.get(k) {
                    if let serde_json::Value::String(s) = v {
                        if s == REDACTED_MASK
                            || (s.contains(REDACTED_MASK) && s.contains("://"))
                        {
                            out.insert(k.clone(), ext_v.clone());
                            continue;
                        }
                    }
                    out.insert(k.clone(), merge_masked_json_secrets(v, ext_v));
                } else {
                    out.insert(k.clone(), v.clone());
                }
            }
            serde_json::Value::Object(out)
        }
        _ => incoming.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn password_encrypt_and_jwt_roundtrip() {
        let crypto = CryptoService::from_master_key("unit-test-master-key-2026");
        let hash = crypto.hash_password("StrongP@ss123").unwrap();
        assert!(crypto.verify_password("StrongP@ss123", &hash));
        assert!(!crypto.verify_password("WrongPass", &hash));

        let enc = crypto.encrypt_secret("db_secret_pw!").unwrap();
        assert!(enc.starts_with("v1:"));
        assert_ne!(enc, "db_secret_pw!");
        assert_eq!(crypto.decrypt_secret(&enc).unwrap(), "db_secret_pw!");

        let tok = crypto.issue_access_token(7, "admin", true).unwrap();
        let claims = crypto.verify_access_token(&tok).unwrap();
        assert_eq!(claims.sub, 7);
        assert_eq!(claims.username, "admin");
        assert!(claims.is_super_admin);
    }

    #[test]
    fn json_secret_mask_and_merge_preserves_original() {
        let orig = serde_json::json!({
            "sasl_password": "real_password",
            "uri": "redis://:redis_secret@10.0.0.1:6379/0",
            "brokers": ["10.0.0.2:9092"]
        });
        let masked = mask_json_secrets(&orig);
        assert_eq!(masked["sasl_password"], REDACTED_MASK);
        assert_eq!(masked["uri"], "redis://:********@10.0.0.1:6379/0");

        let mut updated = masked.clone();
        updated["brokers"] = serde_json::json!(["10.0.0.3:9092"]);
        let merged = merge_masked_json_secrets(&updated, &orig);
        assert_eq!(merged["sasl_password"], "real_password");
        assert_eq!(merged["uri"], "redis://:redis_secret@10.0.0.1:6379/0");
        assert_eq!(merged["brokers"][0], "10.0.0.3:9092");
    }
}
