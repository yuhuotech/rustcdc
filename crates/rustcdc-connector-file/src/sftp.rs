//! Pure-Rust async SFTP client over `russh` (`ring` + `rsa` + `flate2`) and `russh-sftp` 4.0
//! supporting both password and PEM/OpenSSH private-key authentication with zero C/OpenSSL deps.

use anyhow::{anyhow, Context, Result};
use russh::client;
use russh::keys::{
    check_known_hosts, check_known_hosts_path, decode_secret_key, load_secret_key, HashAlg,
    PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate,
};
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::client::SftpSession;
use russh_sftp::protocol::{OpenFlags, StatusCode as SftpStatusCode};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::warn;

fn bytes_to_hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

/// Checks whether `pubkey`'s SHA-256 fingerprint matches `expected`
/// (accepts `SHA256:<base64>`, bare `<base64>`, or hex / colon-hex SHA-256).
pub(crate) fn verify_host_key_fingerprint(pubkey: &PublicKey, expected: &str) -> bool {
    let trimmed = expected.trim();
    if trimmed.is_empty() {
        return false;
    }
    let fp = pubkey.fingerprint(HashAlg::Sha256);
    let canonical = fp.to_string(); // "SHA256:<unpadded-base64>"
    let b64_actual = canonical.strip_prefix("SHA256:").unwrap_or(&canonical);
    let hex_actual = bytes_to_hex_lower(fp.as_bytes());

    let candidate = trimmed
        .strip_prefix("SHA256:")
        .or_else(|| trimmed.strip_prefix("sha256:"))
        .unwrap_or(trimmed)
        .trim();
    if candidate.is_empty() {
        return false;
    }
    if candidate.trim_end_matches('=') == b64_actual {
        return true;
    }
    let candidate_hex: String = candidate
        .chars()
        .filter(|c| *c != ':')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    candidate_hex == hex_actual
}

struct SftpHandler {
    host: String,
    port: u16,
    verify_host_key: bool,
    host_key_fingerprint: Option<String>,
    known_hosts_path: Option<PathBuf>,
}

impl SftpHandler {
    fn verify_server_key(&self, server_public_key: &PublicKeyOrCertificate) -> Result<bool> {
        let pubkey = PublicKey::new(server_public_key.public_key().key_data().clone(), "");
        let actual_fp = pubkey.fingerprint(HashAlg::Sha256).to_string();

        if !self.verify_host_key {
            warn!(
                "SFTP host key verification disabled (verify_ssl=false) for {}:{}; accepting server key {}",
                self.host, self.port, actual_fp
            );
            return Ok(true);
        }

        if let Some(ref expected) = self.host_key_fingerprint {
            if verify_host_key_fingerprint(&pubkey, expected) {
                return Ok(true);
            }
            return Err(anyhow!(
                "SFTP host key fingerprint mismatch for {}:{}: expected '{}', got '{}'",
                self.host,
                self.port,
                expected,
                actual_fp
            ));
        }

        let known_res = match &self.known_hosts_path {
            Some(path) => check_known_hosts_path(&self.host, self.port, &pubkey, path),
            None => check_known_hosts(&self.host, self.port, &pubkey),
        };
        match known_res {
            Ok(true) => Ok(true),
            Ok(false) => Err(anyhow!(
                "SFTP host key for {}:{} ({}) is not trusted in known_hosts and no host_key_fingerprint was configured",
                self.host,
                self.port,
                actual_fp
            )),
            Err(e) => Err(anyhow!(
                "SFTP host key verification failed for {}:{} ({}): {}",
                self.host,
                self.port,
                actual_fp,
                e
            )),
        }
    }
}

impl client::Handler for SftpHandler {
    type Error = anyhow::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        self.verify_server_key(server_public_key)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SftpPathKind {
    File,
    Dir,
    NotFound,
    Other,
}

pub struct SftpAuth {
    pub username: String,
    pub password: String,
    pub private_key_pem: Option<String>,
    pub private_key_path: Option<String>,
    pub passphrase: Option<String>,
    pub verify_host_key: bool,
    pub host_key_fingerprint: Option<String>,
}

pub struct SftpClient {
    session: client::Handle<SftpHandler>,
    sftp: SftpSession,
    timeout: Duration,
}

impl SftpClient {
    pub async fn connect(
        host: &str,
        port: u16,
        auth: &SftpAuth,
        timeout: Duration,
    ) -> Result<Self> {
        let host = host
            .trim()
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host.trim());
        let cfg = client::Config {
            inactivity_timeout: Some(timeout.max(Duration::from_secs(30))),
            ..Default::default()
        };
        let handler = SftpHandler {
            host: host.to_string(),
            port,
            verify_host_key: auth.verify_host_key,
            host_key_fingerprint: auth.host_key_fingerprint.clone(),
            known_hosts_path: None,
        };
        let mut session = tokio::time::timeout(
            timeout,
            client::connect(Arc::new(cfg), (host, port), handler),
        )
        .await
        .map_err(|_| anyhow!("SFTP TCP/SSH connect timed out ({}:{})", host, port))??;

        let mut authed = false;
        if let Some(ref pem) = auth.private_key_pem {
            let key = decode_secret_key(pem, auth.passphrase.as_deref())
                .context("failed to decode SFTP private_key PEM")?;
            let hash_alg = tokio::time::timeout(timeout, session.best_supported_rsa_hash())
                .await
                .map_err(|_| anyhow!("SFTP RSA hash negotiation timed out"))??
                .flatten();
            let key_with_hash = PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg);
            authed = tokio::time::timeout(
                timeout,
                session.authenticate_publickey(&auth.username, key_with_hash),
            )
            .await
            .map_err(|_| anyhow!("SFTP public-key authentication timed out"))??
            .success();
        } else if let Some(ref path) = auth.private_key_path {
            let safe_path = validate_sftp_private_key_path(path)?;
            let key = load_secret_key(&safe_path, auth.passphrase.as_deref())
                .context("failed to load configured SFTP private_key_path")?;
            let hash_alg = tokio::time::timeout(timeout, session.best_supported_rsa_hash())
                .await
                .map_err(|_| anyhow!("SFTP RSA hash negotiation timed out"))??
                .flatten();
            let key_with_hash = PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg);
            authed = tokio::time::timeout(
                timeout,
                session.authenticate_publickey(&auth.username, key_with_hash),
            )
            .await
            .map_err(|_| anyhow!("SFTP public-key authentication timed out"))??
            .success();
        }
        if !authed && !auth.password.is_empty() {
            authed = tokio::time::timeout(
                timeout,
                session.authenticate_password(&auth.username, &auth.password),
            )
            .await
            .map_err(|_| anyhow!("SFTP password authentication timed out"))??
            .success();
        }
        if !authed {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                session.disconnect(russh::Disconnect::AuthCancelledByUser, "auth failed", "en"),
            )
            .await;
            return Err(anyhow!(
                "SFTP authentication failed for user '{}' on {}:{}",
                auth.username,
                host,
                port
            ));
        }

        let channel = tokio::time::timeout(timeout, session.channel_open_session())
            .await
            .map_err(|_| anyhow!("SFTP channel_open_session timed out"))?
            .context("SFTP failed to open SSH session channel")?;
        tokio::time::timeout(timeout, channel.request_subsystem(true, "sftp"))
            .await
            .map_err(|_| anyhow!("SFTP subsystem request timed out"))?
            .context("SFTP subsystem request rejected by SSH server")?;
        let sftp = tokio::time::timeout(timeout, SftpSession::new(channel.into_stream()))
            .await
            .map_err(|_| anyhow!("SFTP session initialization timed out"))?
            .context("failed to initialize SFTP protocol session")?;
        Ok(Self {
            session,
            sftp,
            timeout,
        })
    }

    pub async fn canonicalize(&self, path: &str) -> Result<String> {
        tokio::time::timeout(self.timeout, self.sftp.canonicalize(path))
            .await
            .map_err(|_| anyhow!("SFTP canonicalize '{}' timed out", path))?
            .map_err(|e| anyhow!("SFTP canonicalize '{}' failed: {}", path, e))
    }

    pub async fn stat_kind(&self, path: &str) -> Result<SftpPathKind> {
        let res = tokio::time::timeout(self.timeout, self.sftp.metadata(path))
            .await
            .map_err(|_| anyhow!("SFTP metadata '{}' timed out", path))?;
        match res {
            Ok(meta) => {
                let ft = meta.file_type();
                if ft.is_file() {
                    Ok(SftpPathKind::File)
                } else if ft.is_dir() {
                    Ok(SftpPathKind::Dir)
                } else {
                    Ok(SftpPathKind::Other)
                }
            }
            Err(SftpError::Status(status))
                if status.status_code == SftpStatusCode::NoSuchFile =>
            {
                Ok(SftpPathKind::NotFound)
            }
            Err(e) => Err(anyhow!("SFTP metadata '{}' failed: {}", path, e)),
        }
    }

    pub async fn read_dir(&self, dir: &str) -> Result<Vec<(String, bool, u64)>> {
        let entries = tokio::time::timeout(self.timeout, self.sftp.read_dir(dir))
            .await
            .map_err(|_| anyhow!("SFTP read_dir '{}' timed out", dir))?
            .map_err(|e| anyhow!("SFTP read_dir '{}' failed: {}", dir, e))?;
        let mut out = Vec::new();
        for e in entries {
            let name = e.file_name();
            if name == "." || name == ".." {
                continue;
            }
            let meta = e.metadata();
            let is_dir = meta.is_dir();
            let len = meta.len();
            out.push((name, is_dir, len));
        }
        Ok(out)
    }

    pub async fn mkdir_all(&self, dir: &str) -> Result<()> {
        let mut cur = String::new();
        for seg in dir.split('/').filter(|s| !s.is_empty()) {
            cur.push('/');
            cur.push_str(seg);
            let exists = tokio::time::timeout(self.timeout, self.sftp.try_exists(&cur))
                .await
                .map_err(|_| anyhow!("SFTP try_exists '{}' timed out", cur))?
                .map_err(|e| anyhow!("SFTP try_exists '{}' failed: {}", cur, e))?;
            if !exists {
                let create_res = tokio::time::timeout(self.timeout, self.sftp.create_dir(&cur))
                    .await
                    .map_err(|_| anyhow!("SFTP create_dir '{}' timed out", cur))?;
                if let Err(e) = create_res {
                    // Concurrent task may have created the same directory
                    let exists_now = tokio::time::timeout(self.timeout, self.sftp.try_exists(&cur))
                        .await
                        .map_err(|_| anyhow!("SFTP try_exists '{}' timed out", cur))?
                        .unwrap_or(false);
                    if !exists_now {
                        return Err(anyhow!("SFTP create_dir '{}' failed: {}", cur, e));
                    }
                }
            }
        }
        Ok(())
    }

    pub async fn read_file(&self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let mut file = tokio::time::timeout(self.timeout, self.sftp.open(path))
            .await
            .map_err(|_| anyhow!("SFTP open '{}' timed out", path))?
            .map_err(|e| anyhow!("SFTP open '{}' failed: {}", path, e))?;
        let mut out = Vec::new();
        let mut chunk = [0u8; 32 * 1024];
        loop {
            let n = tokio::time::timeout(self.timeout, file.read(&mut chunk))
                .await
                .map_err(|_| anyhow!("SFTP read '{}' timed out", path))??;
            if n == 0 {
                break;
            }
            if out.len().saturating_add(n) > max_bytes {
                return Err(anyhow!(
                    "SFTP file '{}' exceeds max_object_bytes limit ({} bytes)",
                    path,
                    max_bytes
                ));
            }
            out.extend_from_slice(&chunk[..n]);
        }
        Ok(out)
    }

    pub async fn write_file(&self, path: &str, payload: &[u8]) -> Result<()> {
        let mut file = tokio::time::timeout(
            self.timeout,
            self.sftp.open_with_flags(
                path,
                OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE,
            ),
        )
        .await
        .map_err(|_| anyhow!("SFTP create '{}' timed out", path))?
        .map_err(|e| anyhow!("SFTP create '{}' failed: {}", path, e))?;
        tokio::time::timeout(self.timeout, file.write_all(payload))
            .await
            .map_err(|_| anyhow!("SFTP write '{}' timed out", path))??;
        tokio::time::timeout(self.timeout, file.flush())
            .await
            .map_err(|_| anyhow!("SFTP flush '{}' timed out", path))??;
        tokio::time::timeout(self.timeout, file.shutdown())
            .await
            .map_err(|_| anyhow!("SFTP shutdown '{}' timed out", path))??;
        Ok(())
    }

    pub async fn rename(&self, from: &str, to: &str) -> Result<()> {
        tokio::time::timeout(self.timeout, self.sftp.rename(from, to))
            .await
            .map_err(|_| anyhow!("SFTP rename '{}' -> '{}' timed out", from, to))?
            .map_err(|e| anyhow!("SFTP rename '{}' -> '{}' failed: {}", from, to, e))
    }

    pub async fn remove_file(&self, path: &str) -> Result<()> {
        let res = tokio::time::timeout(self.timeout, self.sftp.remove_file(path))
            .await
            .map_err(|_| anyhow!("SFTP remove_file '{}' timed out", path))?;
        match res {
            Ok(()) => Ok(()),
            Err(SftpError::Status(s)) if s.status_code == SftpStatusCode::NoSuchFile => Ok(()),
            Err(e) => Err(anyhow!("SFTP remove_file '{}' failed: {}", path, e)),
        }
    }

    pub async fn remove_dir(&self, path: &str) -> Result<()> {
        let res = tokio::time::timeout(self.timeout, self.sftp.remove_dir(path))
            .await
            .map_err(|_| anyhow!("SFTP remove_dir '{}' timed out", path))?;
        match res {
            Ok(()) => Ok(()),
            Err(SftpError::Status(s)) if s.status_code == SftpStatusCode::NoSuchFile => Ok(()),
            Err(e) => Err(anyhow!("SFTP remove_dir '{}' failed: {}", path, e)),
        }
    }

    pub async fn close(self) {
        let _ = tokio::time::timeout(self.timeout, self.sftp.close()).await;
        let _ = tokio::time::timeout(
            self.timeout,
            self.session
                .disconnect(russh::Disconnect::ByApplication, "done", "en"),
        )
        .await;
    }
}

fn canonicalize_best_effort(path: &std::path::Path) -> PathBuf {
    let mut cur = path.to_path_buf();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(mut canon) = std::fs::canonicalize(&cur) {
            for seg in tail.into_iter().rev() {
                canon.push(seg);
            }
            return canon;
        }
        let Some(name) = cur.file_name() else {
            return path.to_path_buf();
        };
        tail.push(name.to_os_string());
        if !cur.pop() {
            return path.to_path_buf();
        }
    }
}

/// Defense-in-depth local filesystem path validation shared by local `base_path` and SFTP
/// `private_key_path`: blocks control chars, `..`, `/`, sensitive OS directories, and enforces
/// `RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS` when configured.
pub(crate) fn validate_safe_local_fs_path(raw_path: &str, label: &str) -> Result<PathBuf> {
    if raw_path
        .bytes()
        .any(|b| matches!(b, b'\0' | b'\r' | b'\n'))
    {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: {} contains illegal control characters",
            label
        ));
    }
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("FATAL_POLICY_ERROR: {} must not be empty", label));
    }
    let p = std::path::Path::new(trimmed);
    for comp in p.components() {
        if matches!(comp, std::path::Component::ParentDir) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: {} must not contain '..' path traversal components",
                label
            ));
        }
    }
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(p)
    };
    let resolved = canonicalize_best_effort(&abs);
    if resolved == std::path::Path::new("/") {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: {} must not point to '/'",
            label
        ));
    }
    let blocked_prefixes = [
        "/etc",
        "/private/etc",
        "/proc",
        "/sys",
        "/root",
        "/private/var/root",
        "/dev",
        "/boot",
        "/run",
        "/var/run",
        "/private/var/run",
        "/System",
        "/Library/Keychains",
    ];
    for blocked in blocked_prefixes {
        let bp = std::path::Path::new(blocked);
        if resolved == bp || resolved.starts_with(bp) || abs == bp || abs.starts_with(bp) {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: {} is blocked inside restricted system directory '{}'",
                label,
                blocked
            ));
        }
    }
    if let Ok(roots_env) = std::env::var("RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS") {
        let sep = if cfg!(windows) { ';' } else { ':' };
        let allowed_roots: Vec<PathBuf> = roots_env
            .split(sep)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|r| canonicalize_best_effort(std::path::Path::new(r)))
            .collect();
        if !allowed_roots.is_empty()
            && !allowed_roots.iter().any(|root| resolved.starts_with(root))
        {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: {} is outside RUSTCDC_ALLOWED_LOCAL_FILE_ROOTS",
                label
            ));
        }
    }
    Ok(resolved)
}

pub fn validate_sftp_private_key_path(raw_path: &str) -> Result<PathBuf> {
    validate_safe_local_fs_path(raw_path, "SFTP private_key_path")
}

#[cfg(test)]
mod tests {
    use super::*;
    use russh::client::Handler;
    use russh::keys::known_hosts::learn_known_hosts_path;

    // Static Ed25519 public key for deterministic host-key verification tests
    const TEST_PUBKEY_A: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl test-a";
    const TEST_PUBKEY_B: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFx8g7G9j8P7V4oY5X5bH3uQ8L5zV4mQ5r2X5mN8wL2K test-b";

    #[tokio::test]
    async fn file1_sftp_host_key_verification_checks_fingerprint_and_known_hosts() {
        let key_a = PublicKey::from_openssh(TEST_PUBKEY_A).unwrap();
        let key_b = PublicKey::from_openssh(TEST_PUBKEY_B).unwrap();
        let fp_a = key_a.fingerprint(HashAlg::Sha256);
        let fp_a_str = fp_a.to_string(); // "SHA256:..."
        let fp_a_b64 = fp_a_str.strip_prefix("SHA256:").unwrap().to_string();
        let fp_a_hex = bytes_to_hex_lower(fp_a.as_bytes());

        // 1. verify_host_key=false accepts with warning
        let mut insecure = SftpHandler {
            host: "sftp.example.com".into(),
            port: 22,
            verify_host_key: false,
            host_key_fingerprint: None,
            known_hosts_path: None,
        };
        assert!(insecure
            .check_server_key(&PublicKeyOrCertificate::from(key_a.clone()))
            .await
            .unwrap());

        // 2. verify_host_key=true with matching SHA256 fingerprint (canonical, bare b64, hex)
        for fp_cfg in [fp_a_str.clone(), fp_a_b64, fp_a_hex] {
            let mut h = SftpHandler {
                host: "sftp.example.com".into(),
                port: 22,
                verify_host_key: true,
                host_key_fingerprint: Some(fp_cfg),
                known_hosts_path: None,
            };
            assert!(h
                .check_server_key(&PublicKeyOrCertificate::from(key_a.clone()))
                .await
                .unwrap());
            // Mismatched key must be rejected
            assert!(h
                .check_server_key(&PublicKeyOrCertificate::from(key_b.clone()))
                .await
                .is_err());
        }

        // 3. verify_host_key=true with known_hosts file (trusted, untrusted, changed key)
        let tmp = tempfile::tempdir().unwrap();
        let kh_path = tmp.path().join("known_hosts");

        // Missing known_hosts entry must be rejected
        let mut h_kh = SftpHandler {
            host: "sftp.internal".into(),
            port: 2222,
            verify_host_key: true,
            host_key_fingerprint: None,
            known_hosts_path: Some(kh_path.clone()),
        };
        assert!(h_kh
            .check_server_key(&PublicKeyOrCertificate::from(key_a.clone()))
            .await
            .is_err());

        // Learn key_a into known_hosts -> key_a accepted, key_b rejected (KeyChanged)
        learn_known_hosts_path("sftp.internal", 2222, &key_a, &kh_path).unwrap();
        assert!(h_kh
            .check_server_key(&PublicKeyOrCertificate::from(key_a.clone()))
            .await
            .unwrap());
        assert!(h_kh
            .check_server_key(&PublicKeyOrCertificate::from(key_b.clone()))
            .await
            .is_err());
    }

    #[test]
    fn sftp_private_key_path_validator_blocks_traversal_control_chars_and_system_dirs() {
        assert!(validate_sftp_private_key_path("/tmp/../etc/passwd").is_err());
        assert!(validate_sftp_private_key_path("/tmp/key\n").is_err());
        assert!(validate_sftp_private_key_path("/tmp/key\0").is_err());
        assert!(validate_sftp_private_key_path("/").is_err());
        assert!(validate_sftp_private_key_path("/root/.ssh/id_rsa").is_err());
        assert!(validate_sftp_private_key_path("/etc/ssh/ssh_host_rsa_key").is_err());
        assert!(validate_sftp_private_key_path("/tmp/rustcdc_valid_sftp_key").is_ok());

        // Non-existent child under a symlinked parent must canonicalize the deepest existing ancestor
        let td = tempfile::tempdir().unwrap();
        let real_root = td.path().join("real_root");
        std::fs::create_dir_all(&real_root).unwrap();
        #[cfg(unix)]
        {
            let link_root = td.path().join("link_root");
            std::os::unix::fs::symlink(&real_root, &link_root).unwrap();
            let non_existent_child = link_root.join("new_export_dir");
            let resolved =
                validate_safe_local_fs_path(non_existent_child.to_str().unwrap(), "test").unwrap();
            let expected = std::fs::canonicalize(&real_root)
                .unwrap()
                .join("new_export_dir");
            assert_eq!(resolved, expected);

            // Symlink pointing to /etc with a non-existent child must be blocked
            let evil_link = td.path().join("etc_link");
            std::os::unix::fs::symlink("/etc", &evil_link).unwrap();
            let evil_child = evil_link.join("future_subdir");
            assert!(
                validate_safe_local_fs_path(evil_child.to_str().unwrap(), "test").is_err(),
                "symlink ancestor escaping to /etc must be blocked even if leaf does not exist"
            );
        }
    }
}
