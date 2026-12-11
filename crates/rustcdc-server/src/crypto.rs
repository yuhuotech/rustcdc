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

    /// Offloads CPU-intensive Argon2id hashing onto Tokio's blocking pool so async HTTP workers never stall.
    pub async fn hash_password_async(&self, password: String) -> Result<String> {
        tokio::task::spawn_blocking(move || {
            let mut salt_bytes = [0u8; 16];
            rand::thread_rng().fill_bytes(&mut salt_bytes);
            let salt = SaltString::encode_b64(&salt_bytes)
                .map_err(|e| anyhow!("failed to encode salt: {}", e))?;
            let hash = Argon2::default()
                .hash_password(password.as_bytes(), &salt)
                .map_err(|e| anyhow!("argon2 hash failed: {}", e))?
                .to_string();
            Ok(hash)
        })
        .await
        .map_err(|e| anyhow!("argon2 hash worker panicked: {}", e))?
    }

    /// Offloads CPU-intensive Argon2id password verification onto Tokio's blocking pool.
    pub async fn verify_password_async(&self, password: String, hash: String) -> bool {
        tokio::task::spawn_blocking(move || {
            let Ok(parsed) = PasswordHash::new(&hash) else {
                return false;
            };
            Argon2::default()
                .verify_password(password.as_bytes(), &parsed)
                .is_ok()
        })
        .await
        .unwrap_or(false)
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

/// Constant-time string comparison via equal-length SHA-256 digest XOR fold (no length leak).
pub fn constant_time_str_eq(a: &str, b: &str) -> bool {
    let da = Sha256::digest(a.as_bytes());
    let db = Sha256::digest(b.as_bytes());
    let mut diff = 0u8;
    for (x, y) in da.iter().zip(db.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

pub const REDACTED_MASK: &str = "********";

pub fn is_sensitive_key(key: &str) -> bool {
    let lk = key.to_ascii_lowercase();
    if matches!(
        lk.as_str(),
        "token_type" | "private_key_path" | "auth_mode" | "auth_type"
    ) {
        return false;
    }
    lk.contains("password")
        || lk.contains("passphrase")
        || lk.contains("secret")
        || lk.contains("token")
        || lk.contains("api_key")
        || lk.contains("private_key")
        || lk.contains("access_key_secret")
        || lk.contains("webhook")
        || lk.contains("smtp_pass")
}

pub fn redact_uri_creds(raw: &str) -> String {
    rustcdc_protocol::redact_uri_creds_with_mask(raw, REDACTED_MASK)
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

fn extract_uri_password(raw: &str) -> Option<&str> {
    let scheme_pos = raw.find("://")?;
    let tail = &raw[scheme_pos + 3..];
    let delim_end = tail
        .find(['/', '?', '#', ' ', '\t', '\r', '\n'])
        .unwrap_or(tail.len());
    let next_scheme_end = tail.find("://").unwrap_or(tail.len());
    let authority = &tail[..delim_end.min(next_scheme_end)];
    let at_pos = authority.rfind('@')?;
    let userinfo = &authority[..at_pos];
    let colon_pos = userinfo.find(':')?;
    Some(&userinfo[colon_pos + 1..])
}

fn replace_masked_uri_password(incoming: &str, existing: &str) -> Option<String> {
    let ext_pass = extract_uri_password(existing)?;
    let scheme_pos = incoming.find("://")?;
    let after_scheme = scheme_pos + 3;
    let tail = &incoming[after_scheme..];
    let delim_end = tail
        .find(['/', '?', '#', ' ', '\t', '\r', '\n'])
        .unwrap_or(tail.len());
    let next_scheme_end = tail.find("://").unwrap_or(tail.len());
    let auth_end = delim_end.min(next_scheme_end);
    let authority = &tail[..auth_end];
    let at_pos = authority.rfind('@')?;
    let userinfo = &authority[..at_pos];
    let colon_pos = userinfo.find(':')?;
    if &userinfo[colon_pos + 1..] != REDACTED_MASK {
        return None;
    }
    let mut out = String::with_capacity(incoming.len() + ext_pass.len());
    out.push_str(&incoming[..after_scheme]);
    out.push_str(&userinfo[..=colon_pos]);
    out.push_str(ext_pass);
    out.push_str(&authority[at_pos..]);
    out.push_str(&tail[auth_end..]);
    Some(out)
}

/// Preserves existing encrypted/secret JSON values when user sends back masked placeholders on update.
pub fn merge_masked_json_secrets(
    incoming: &serde_json::Value,
    existing: &serde_json::Value,
) -> serde_json::Value {
    match (incoming, existing) {
        (serde_json::Value::String(s), ext_v) if s == REDACTED_MASK => ext_v.clone(),
        (serde_json::Value::String(s), serde_json::Value::String(ext_s))
            if s.contains(REDACTED_MASK) && s.contains("://") =>
        {
            if let Some(merged) = replace_masked_uri_password(s, ext_s) {
                if !merged.contains(REDACTED_MASK) {
                    return serde_json::Value::String(merged);
                }
            }
            serde_json::Value::String(ext_s.clone())
        }
        (serde_json::Value::String(s), ext_v)
            if s.contains(REDACTED_MASK) && s.contains("://") =>
        {
            ext_v.clone()
        }
        (serde_json::Value::Object(inc_map), serde_json::Value::Object(ext_map)) => {
            let mut out = serde_json::Map::new();
            for (k, v) in inc_map {
                if let Some(ext_v) = ext_map.get(k) {
                    out.insert(k.clone(), merge_masked_json_secrets(v, ext_v));
                } else {
                    out.insert(k.clone(), v.clone());
                }
            }
            serde_json::Value::Object(out)
        }
        (serde_json::Value::Array(inc_arr), serde_json::Value::Array(ext_arr)) => {
            let out = inc_arr
                .iter()
                .enumerate()
                .map(|(idx, v)| match ext_arr.get(idx) {
                    Some(ext_v) => merge_masked_json_secrets(v, ext_v),
                    None => v.clone(),
                })
                .collect();
            serde_json::Value::Array(out)
        }
        _ => incoming.clone(),
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct KeyRotationReport {
    pub dry_run: bool,
    pub data_sources_rotated: usize,
    pub agent_nodes_rotated: usize,
    pub alert_channels_rotated: usize,
    pub sso_providers_rotated: usize,
    pub migration_profiles_rotated: usize,
}

fn reencrypt_field(old_c: &CryptoService, new_c: &CryptoService, raw: &str, label: &str) -> Result<Option<String>> {
    if raw.is_empty() || !raw.starts_with(ENC_PREFIX) {
        return Ok(None);
    }
    let plain = old_c
        .decrypt_secret(raw)
        .with_context(|| format!("failed to decrypt {} with old master key", label))?;
    let next = new_c.encrypt_secret(&plain)?;
    Ok(Some(next))
}

/// Safely rotates all AES-256-GCM encrypted credentials across metadata tables in two phases:
/// Phase 1 validates decryption of EVERY secret with `old_key`; only if 100% succeed does Phase 2
/// write re-encrypted values using `new_key` (unless `dry_run` is true).
pub async fn rotate_master_key_in_db(
    db: &crate::db::MetaDb,
    old_key: &str,
    new_key: &str,
    dry_run: bool,
) -> Result<KeyRotationReport> {
    if old_key.is_empty() || new_key.is_empty() {
        return Err(anyhow!("old_key and new_key must not be empty"));
    }
    if old_key == new_key {
        return Err(anyhow!("new_key must differ from old_key"));
    }
    let old_c = CryptoService::from_master_key(old_key);
    let new_c = CryptoService::from_master_key(new_key);

    // Phase 1: decrypt & prepare all re-encrypted rows in memory before any write
    let ds_rows = db
        .fetch_all(
            "SELECT id, password_encrypted, extra_config_encrypted FROM data_sources",
            vec![],
        )
        .await?;
    let mut ds_updates: Vec<(i64, String, String)> = Vec::new();
    for r in ds_rows {
        let id = r.get_i64("id")?;
        let pw = r.get_str("password_encrypted")?;
        let ex = r.get_str("extra_config_encrypted")?;
        let new_pw = reencrypt_field(&old_c, &new_c, &pw, &format!("data_sources#{}.password", id))?;
        let new_ex = reencrypt_field(&old_c, &new_c, &ex, &format!("data_sources#{}.extra_config", id))?;
        if new_pw.is_some() || new_ex.is_some() {
            ds_updates.push((id, new_pw.unwrap_or(pw), new_ex.unwrap_or(ex)));
        }
    }

    let node_rows = db
        .fetch_all("SELECT id, node_secret_encrypted FROM agent_nodes", vec![])
        .await?;
    let mut node_updates: Vec<(i64, String)> = Vec::new();
    for r in node_rows {
        let id = r.get_i64("id")?;
        let sec = r.get_str("node_secret_encrypted")?;
        if let Some(new_sec) = reencrypt_field(&old_c, &new_c, &sec, &format!("agent_nodes#{}", id))? {
            node_updates.push((id, new_sec));
        }
    }

    let ch_rows = db
        .fetch_all("SELECT id, config_encrypted FROM alert_channels", vec![])
        .await?;
    let mut ch_updates: Vec<(i64, String)> = Vec::new();
    for r in ch_rows {
        let id = r.get_i64("id")?;
        let cfg = r.get_str("config_encrypted")?;
        if let Some(new_cfg) = reencrypt_field(&old_c, &new_c, &cfg, &format!("alert_channels#{}", id))? {
            ch_updates.push((id, new_cfg));
        }
    }

    // Optional SSO providers table (if migration 0002 applied)
    let mut sso_updates: Vec<(i64, String)> = Vec::new();
    if db.table_exists("sso_providers").await? {
        let sso_rows = db
            .fetch_all("SELECT id, client_secret_encrypted FROM sso_providers", vec![])
            .await?;
        for r in sso_rows {
            let id = r.get_i64("id")?;
            let sec = r.get_str("client_secret_encrypted")?;
            if let Some(new_sec) =
                reencrypt_field(&old_c, &new_c, &sec, &format!("sso_providers#{}", id))?
            {
                sso_updates.push((id, new_sec));
            }
        }
    }

    // Optional migration_profiles table (if migration 0004 applied)
    let mut mig_updates: Vec<(i64, String)> = Vec::new();
    if db.table_exists("migration_profiles").await? {
        let mig_rows = db
            .fetch_all("SELECT id, credentials_enc FROM migration_profiles", vec![])
            .await?;
        for r in mig_rows {
            let id = r.get_i64("id")?;
            let creds = r.get_str("credentials_enc")?;
            if let Some(new_creds) =
                reencrypt_field(&old_c, &new_c, &creds, &format!("migration_profiles#{}", id))?
            {
                mig_updates.push((id, new_creds));
            }
        }
    }

    let report = KeyRotationReport {
        dry_run,
        data_sources_rotated: ds_updates.len(),
        agent_nodes_rotated: node_updates.len(),
        alert_channels_rotated: ch_updates.len(),
        sso_providers_rotated: sso_updates.len(),
        migration_profiles_rotated: mig_updates.len(),
    };
    if dry_run {
        return Ok(report);
    }

    // Phase 2: persist all updated ciphertexts atomically inside a single DB transaction
    let now = crate::db::now_iso();
    let mut tx_ops: Vec<(String, Vec<crate::db::DbParam>)> = Vec::with_capacity(
        ds_updates.len() + node_updates.len() + ch_updates.len() + sso_updates.len() + mig_updates.len(),
    );
    for (id, pw, ex) in ds_updates {
        tx_ops.push((
            "UPDATE data_sources SET password_encrypted = ?, extra_config_encrypted = ?, updated_at = ? WHERE id = ?".to_string(),
            vec![pw.into(), ex.into(), now.clone().into(), id.into()],
        ));
    }
    for (id, sec) in node_updates {
        tx_ops.push((
            "UPDATE agent_nodes SET node_secret_encrypted = ?, updated_at = ? WHERE id = ?".to_string(),
            vec![sec.into(), now.clone().into(), id.into()],
        ));
    }
    for (id, cfg) in ch_updates {
        tx_ops.push((
            "UPDATE alert_channels SET config_encrypted = ?, updated_at = ? WHERE id = ?".to_string(),
            vec![cfg.into(), now.clone().into(), id.into()],
        ));
    }
    for (id, sec) in sso_updates {
        tx_ops.push((
            "UPDATE sso_providers SET client_secret_encrypted = ?, updated_at = ? WHERE id = ?".to_string(),
            vec![sec.into(), now.clone().into(), id.into()],
        ));
    }
    for (id, creds) in mig_updates {
        tx_ops.push((
            "UPDATE migration_profiles SET credentials_enc = ?, updated_at = ? WHERE id = ?".to_string(),
            vec![creds.into(), now.clone().into(), id.into()],
        ));
    }
    db.execute_batch_in_tx(tx_ops).await?;

    crate::services::audit::record_audit(
        db,
        None,
        None,
        Some("cli:rotate-master-key"),
        None,
        "system.master_key.rotate",
        "system",
        None,
        serde_json::to_value(&report).unwrap_or_default(),
    )
    .await;

    Ok(report)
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
            "ssh_passphrase": "real_ssh_passphrase",
            "uri": "redis://:redis_secret@10.0.0.1:6379/0",
            "brokers": ["10.0.0.2:9092"],
            "endpoints": [
                { "host": "a", "api_token": "tok_a" },
                { "host": "b", "private_key_passphrase": "kp_b" }
            ]
        });
        let masked = mask_json_secrets(&orig);
        assert_eq!(masked["sasl_password"], REDACTED_MASK);
        assert_eq!(masked["ssh_passphrase"], REDACTED_MASK);
        assert_eq!(masked["uri"], "redis://:********@10.0.0.1:6379/0");
        assert_eq!(masked["endpoints"][0]["api_token"], REDACTED_MASK);
        assert_eq!(masked["endpoints"][1]["private_key_passphrase"], REDACTED_MASK);

        let mut updated = masked.clone();
        updated["brokers"] = serde_json::json!(["10.0.0.3:9092"]);
        updated["endpoints"][0]["host"] = serde_json::json!("a_new");
        let merged = merge_masked_json_secrets(&updated, &orig);
        assert_eq!(merged["sasl_password"], "real_password");
        assert_eq!(merged["ssh_passphrase"], "real_ssh_passphrase");
        assert_eq!(merged["uri"], "redis://:redis_secret@10.0.0.1:6379/0");
        assert_eq!(merged["brokers"][0], "10.0.0.3:9092");
        assert_eq!(merged["endpoints"][0]["host"], "a_new");
        assert_eq!(merged["endpoints"][0]["api_token"], "tok_a");
        assert_eq!(merged["endpoints"][1]["private_key_passphrase"], "kp_b");

        assert!(constant_time_str_eq("same_secret_123", "same_secret_123"));
        assert!(!constant_time_str_eq("same_secret_123", "same_secret_124"));
        assert!(!constant_time_str_eq("short", "longer_value"));
    }

    #[tokio::test]
    async fn master_key_rotation_dry_run_and_apply_work() {
        let db = crate::db::MetaDb::connect("sqlite::memory:").await.unwrap();
        db.run_migrations().await.unwrap();
        let old_key = "old-master-key-111111";
        let new_key = "new-master-key-222222";
        let old_c = CryptoService::from_master_key(old_key);
        let now = crate::db::now_iso();

        let proj_id = db
            .insert_returning_id(
                "INSERT INTO projects (name, code, created_at, updated_at) VALUES ('p1', 'p1', ?, ?)",
                vec![now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let rg_id = db
            .insert_returning_id(
                "INSERT INTO resource_groups (name, group_type, max_concurrency, status, created_at, updated_at) VALUES ('rg1', 'mixed', 8, 'active', ?, ?)",
                vec![now.clone().into(), now.clone().into()],
            )
            .await
            .unwrap();
        let node_enc = old_c.encrypt_secret("secret-node-token").unwrap();
        db.execute(
            "INSERT INTO agent_nodes (resource_group_id, name, node_key, node_secret_encrypted, status, max_slots, created_at, updated_at) VALUES (?, 'n1', 'nk1', ?, 'offline', 8, ?, ?)",
            vec![rg_id.into(), node_enc.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();
        let mig_enc = old_c.encrypt_secret("{\"access_key_secret\":\"cloud-sk\"}").unwrap();
        db.execute(
            "INSERT INTO migration_profiles (project_id, name, provider, region, credentials_enc, created_at, updated_at) VALUES (?, 'prof1', 'tencent_wedata', 'ap-shanghai', ?, ?, ?)",
            vec![proj_id.into(), mig_enc.into(), now.clone().into(), now.clone().into()],
        )
        .await
        .unwrap();

        // Wrong old key must fail cleanly before any mutation
        assert!(rotate_master_key_in_db(&db, "wrong-key", new_key, false).await.is_err());

        // Dry run validates without mutating
        let dry = rotate_master_key_in_db(&db, old_key, new_key, true).await.unwrap();
        assert_eq!(dry.agent_nodes_rotated, 1);
        assert_eq!(dry.migration_profiles_rotated, 1);

        // Apply rotation atomically in a transaction
        let applied = rotate_master_key_in_db(&db, old_key, new_key, false).await.unwrap();
        assert_eq!(applied.agent_nodes_rotated, 1);
        assert_eq!(applied.migration_profiles_rotated, 1);

        let row = db
            .fetch_optional("SELECT node_secret_encrypted FROM agent_nodes WHERE node_key = 'nk1'", vec![])
            .await
            .unwrap()
            .unwrap();
        let mig_row = db
            .fetch_optional("SELECT credentials_enc FROM migration_profiles WHERE name = 'prof1'", vec![])
            .await
            .unwrap()
            .unwrap();
        let new_c = CryptoService::from_master_key(new_key);
        assert_eq!(
            new_c.decrypt_secret(&row.get_str("node_secret_encrypted").unwrap()).unwrap(),
            "secret-node-token"
        );
        assert_eq!(
            new_c.decrypt_secret(&mig_row.get_str("credentials_enc").unwrap()).unwrap(),
            "{\"access_key_secret\":\"cloud-sk\"}"
        );
        assert!(old_c.decrypt_secret(&row.get_str("node_secret_encrypted").unwrap()).is_err());
        assert!(old_c.decrypt_secret(&mig_row.get_str("credentials_enc").unwrap()).is_err());
    }

    #[test]
    fn secret_masking_uri_redaction_and_migration_credentials_debug() {
        // 1. Multi-URI & query-delimited URIs redact every password
        let multi = "mongodb://u1:PASS_ONE@h1:27017?rs=a mongodb://u2:PASS_TWO@h2:27017/db";
        let redacted = redact_uri_creds(multi);
        assert!(!redacted.contains("PASS_ONE"), "leaked 1st password: {}", redacted);
        assert!(!redacted.contains("PASS_TWO"), "leaked 2nd password: {}", redacted);
        assert!(redacted.contains("u1:********@h1:27017?rs=a"));
        assert!(redacted.contains("u2:********@h2:27017/db"));

        // 2. Non-secret metadata keys are NOT masked, while real secrets ARE masked
        let cfg = serde_json::json!({
            "token_type": "KEYPAIR_JWT",
            "private_key_path": "/etc/rustcdc/keys/id_ed25519",
            "auth_mode": "oauth",
            "bearer_token": "real-token",
            "private_key": "-----BEGIN PRIVATE KEY-----",
            "password": "p1",
            "webhook_url": "https://hooks.example.com/secret"
        });
        let masked = mask_json_secrets(&cfg);
        assert_eq!(masked["token_type"], "KEYPAIR_JWT");
        assert_eq!(masked["private_key_path"], "/etc/rustcdc/keys/id_ed25519");
        assert_eq!(masked["auth_mode"], "oauth");
        assert_eq!(masked["bearer_token"], REDACTED_MASK);
        assert_eq!(masked["private_key"], REDACTED_MASK);
        assert_eq!(masked["password"], REDACTED_MASK);
        assert_eq!(masked["webhook_url"], REDACTED_MASK);

        // 3. Updating mongo_uri host/query while keeping masked password preserves the real password
        let existing = serde_json::json!({
            "mongo_uri": "mongodb://admin:REAL_PASS@old.host:27017/db?authSource=admin"
        });
        let incoming = serde_json::json!({
            "mongo_uri": "mongodb://admin:********@new.host:27017/db2?authSource=admin"
        });
        let merged = merge_masked_json_secrets(&incoming, &existing);
        assert_eq!(
            merged["mongo_uri"],
            "mongodb://admin:REAL_PASS@new.host:27017/db2?authSource=admin"
        );

        // 4. MigrationCredentials Debug must never leak access_key_secret or security_token
        let creds = crate::services::migration::MigrationCredentials {
            access_key_id: "AKID_PUBLIC".into(),
            access_key_secret: "SUPER_SECRET_AK_SK".into(),
            security_token: Some("STS_SECRET_TOKEN".into()),
        };
        let dbg = format!("{:?}", creds);
        assert!(!dbg.contains("SUPER_SECRET_AK_SK"), "leaked secret in Debug: {}", dbg);
        assert!(!dbg.contains("STS_SECRET_TOKEN"), "leaked token in Debug: {}", dbg);
    }
}
