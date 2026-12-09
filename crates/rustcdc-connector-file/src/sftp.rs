//! Pure-Rust async SFTP client over `russh` (`ring` + `rsa` + `flate2`) and `russh-sftp` 4.0
//! supporting both password and PEM/OpenSSH private-key authentication with zero C/OpenSSL deps.

use anyhow::{anyhow, Context, Result};
use russh::client;
use russh::keys::{decode_secret_key, load_secret_key, PrivateKeyWithHashAlg};
use russh_sftp::client::SftpSession;
use russh_sftp::protocol::OpenFlags;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct SftpHandler;

impl client::Handler for SftpHandler {
    type Error = anyhow::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

pub struct SftpAuth {
    pub username: String,
    pub password: String,
    pub private_key_pem: Option<String>,
    pub private_key_path: Option<String>,
    pub passphrase: Option<String>,
}

pub struct SftpClient {
    _session: client::Handle<SftpHandler>,
    sftp: SftpSession,
}

impl SftpClient {
    pub async fn connect(
        host: &str,
        port: u16,
        auth: &SftpAuth,
        timeout: Duration,
    ) -> Result<Self> {
        let mut cfg = client::Config::default();
        cfg.inactivity_timeout = Some(timeout.max(Duration::from_secs(30)));
        let mut session = tokio::time::timeout(
            timeout,
            client::connect(Arc::new(cfg), (host, port), SftpHandler),
        )
        .await
        .map_err(|_| anyhow!("SFTP TCP/SSH connect timed out ({}:{})", host, port))??;

        let mut authed = false;
        if let Some(ref pem) = auth.private_key_pem {
            let key = decode_secret_key(pem, auth.passphrase.as_deref())
                .context("failed to decode SFTP private_key PEM")?;
            let hash_alg = session.best_supported_rsa_hash().await?.flatten();
            let key_with_hash = PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg);
            authed = session
                .authenticate_publickey(&auth.username, key_with_hash)
                .await?
                .success();
        } else if let Some(ref path) = auth.private_key_path {
            let key = load_secret_key(path, auth.passphrase.as_deref())
                .with_context(|| format!("failed to load SFTP private_key_path '{}'", path))?;
            let hash_alg = session.best_supported_rsa_hash().await?.flatten();
            let key_with_hash = PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg);
            authed = session
                .authenticate_publickey(&auth.username, key_with_hash)
                .await?
                .success();
        }
        if !authed && !auth.password.is_empty() {
            authed = session
                .authenticate_password(&auth.username, &auth.password)
                .await?
                .success();
        }
        if !authed {
            return Err(anyhow!(
                "SFTP authentication failed for user '{}' on {}:{}",
                auth.username,
                host,
                port
            ));
        }

        let channel = session
            .channel_open_session()
            .await
            .context("SFTP failed to open SSH session channel")?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .context("SFTP subsystem request rejected by SSH server")?;
        let sftp = SftpSession::new(channel.into_stream())
            .await
            .context("failed to initialize SFTP protocol session")?;
        Ok(Self {
            _session: session,
            sftp,
        })
    }

    pub async fn canonicalize(&self, path: &str) -> Result<String> {
        self.sftp
            .canonicalize(path)
            .await
            .map_err(|e| anyhow!("SFTP canonicalize '{}' failed: {}", path, e))
    }

    pub async fn read_dir(&self, dir: &str) -> Result<Vec<(String, bool, u64)>> {
        let entries = self
            .sftp
            .read_dir(dir)
            .await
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
            if !self.sftp.try_exists(&cur).await.unwrap_or(false) {
                let _ = self.sftp.create_dir(&cur).await;
            }
        }
        Ok(())
    }

    pub async fn read_file(&self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let mut file = self
            .sftp
            .open(path)
            .await
            .map_err(|e| anyhow!("SFTP open '{}' failed: {}", path, e))?;
        let mut out = Vec::new();
        let mut chunk = [0u8; 32 * 1024];
        loop {
            let n = file.read(&mut chunk).await?;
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
        let mut file = self
            .sftp
            .open_with_flags(
                path,
                OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE,
            )
            .await
            .map_err(|e| anyhow!("SFTP create '{}' failed: {}", path, e))?;
        file.write_all(payload).await?;
        file.flush().await?;
        file.shutdown().await?;
        Ok(())
    }

    pub async fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.sftp
            .rename(from, to)
            .await
            .map_err(|e| anyhow!("SFTP rename '{}' -> '{}' failed: {}", from, to, e))
    }

    pub async fn remove_file(&self, path: &str) -> Result<()> {
        self.sftp
            .remove_file(path)
            .await
            .map_err(|e| anyhow!("SFTP remove_file '{}' failed: {}", path, e))
    }

    pub async fn remove_dir(&self, path: &str) -> Result<()> {
        let _ = self.sftp.remove_dir(path).await;
        Ok(())
    }
}
