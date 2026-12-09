//! Pure-Rust async RFC 959 passive FTP & explicit TLS FTPS client over `tokio::net::TcpStream`
//! and `tokio-rustls` (zero C/OpenSSL dependencies).

use anyhow::{anyhow, Context, Result};
use rustls::pki_types::ServerName;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

enum FtpStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl FtpStream {
    async fn write_all_flush(&mut self, buf: &[u8]) -> Result<()> {
        match self {
            FtpStream::Plain(s) => {
                s.write_all(buf).await?;
                s.flush().await?;
            }
            FtpStream::Tls(s) => {
                s.write_all(buf).await?;
                s.flush().await?;
            }
        }
        Ok(())
    }

    async fn read_to_end_bounded(&mut self, max_bytes: usize) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            let n = match self {
                FtpStream::Plain(s) => s.read(&mut chunk).await?,
                FtpStream::Tls(s) => s.read(&mut chunk).await?,
            };
            if n == 0 {
                break;
            }
            if out.len().saturating_add(n) > max_bytes {
                return Err(anyhow!(
                    "FTP file transfer exceeded max_object_bytes limit ({} bytes)",
                    max_bytes
                ));
            }
            out.extend_from_slice(&chunk[..n]);
        }
        Ok(out)
    }

    async fn shutdown_clean(&mut self) {
        match self {
            FtpStream::Plain(s) => {
                let _ = s.shutdown().await;
            }
            FtpStream::Tls(s) => {
                let _ = s.shutdown().await;
            }
        }
    }
}

async fn read_ftp_response<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> Result<(u16, String)> {
    let mut first_line = String::new();
    let n = reader.read_line(&mut first_line).await?;
    if n == 0 {
        return Err(anyhow!("FTP control connection closed unexpectedly"));
    }
    let trimmed = first_line.trim_end_matches(['\r', '\n']);
    if trimmed.len() < 3 {
        return Err(anyhow!("malformed FTP response: '{}'", trimmed));
    }
    let code: u16 = trimmed[..3]
        .parse()
        .with_context(|| format!("invalid FTP status code in '{}'", trimmed))?;
    let mut full = trimmed.to_string();
    // Multi-line FTP response: `XYZ-...` continues until `XYZ ...`
    if trimmed.as_bytes().get(3) == Some(&b'-') {
        let end_prefix = format!("{} ", &trimmed[..3]);
        loop {
            let mut line = String::new();
            let rn = reader.read_line(&mut line).await?;
            if rn == 0 {
                break;
            }
            let lt = line.trim_end_matches(['\r', '\n']);
            full.push('\n');
            full.push_str(lt);
            if lt.starts_with(&end_prefix) {
                break;
            }
        }
    }
    Ok((code, full))
}

fn build_tls_connector(verify_ssl: bool) -> Result<TlsConnector> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = if verify_ssl {
        rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth()
    } else {
        rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth()
    };
    Ok(TlsConnector::from(Arc::new(cfg)))
}

#[derive(Debug)]
struct NoCertificateVerification;

impl rustls::client::danger::ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Parses RFC 959 `227 Entering Passive Mode (h1,h2,h3,h4,p1,p2)` into `(host, port)`.
pub(crate) fn parse_pasv_addr(resp: &str) -> Result<(String, u16)> {
    let start = resp
        .find('(')
        .ok_or_else(|| anyhow!("PASV response missing '(': {}", resp))?;
    let end = resp[start + 1..]
        .find(')')
        .map(|i| start + 1 + i)
        .ok_or_else(|| anyhow!("PASV response missing ')': {}", resp))?;
    let nums: Vec<u16> = resp[start + 1..end]
        .split(',')
        .map(|s| s.trim().parse::<u16>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| anyhow!("invalid PASV tuple in '{}'", resp))?;
    if nums.len() != 6 {
        return Err(anyhow!("expected 6 integers in PASV response '{}'", resp));
    }
    let ip = format!("{}.{}.{}.{}", nums[0], nums[1], nums[2], nums[3]);
    let port = nums[4] * 256 + nums[5];
    Ok((ip, port))
}

/// Parses RFC 2428 `229 Entering Extended Passive Mode (|||port|)` into `port`.
pub(crate) fn parse_epsv_port(resp: &str) -> Result<u16> {
    let start = resp
        .find('(')
        .ok_or_else(|| anyhow!("EPSV response missing '(': {}", resp))?;
    let end = resp[start + 1..]
        .find(')')
        .map(|i| start + 1 + i)
        .ok_or_else(|| anyhow!("EPSV response missing ')': {}", resp))?;
    let inner = &resp[start + 1..end];
    let delim = inner
        .chars()
        .next()
        .ok_or_else(|| anyhow!("empty EPSV payload"))?;
    let parts: Vec<&str> = inner.split(delim).collect();
    if parts.len() < 4 {
        return Err(anyhow!("malformed EPSV payload '{}'", inner));
    }
    parts[3]
        .trim()
        .parse::<u16>()
        .map_err(|_| anyhow!("invalid EPSV port in '{}'", resp))
}

pub struct FtpClient {
    host: String,
    use_tls: bool,
    verify_ssl: bool,
    timeout: Duration,
    ctrl: FtpControl,
}

enum FtpControl {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<TlsStream<TcpStream>>>),
}

impl FtpControl {
    async fn read_response(&mut self) -> Result<(u16, String)> {
        match self {
            FtpControl::Plain(r) => read_ftp_response(r).await,
            FtpControl::Tls(r) => read_ftp_response(r).await,
        }
    }

    async fn send_cmd(&mut self, cmd: &str) -> Result<(u16, String)> {
        let wire = format!("{}\r\n", cmd);
        match self {
            FtpControl::Plain(r) => {
                r.get_mut().write_all(wire.as_bytes()).await?;
                r.get_mut().flush().await?;
            }
            FtpControl::Tls(r) => {
                r.get_mut().write_all(wire.as_bytes()).await?;
                r.get_mut().flush().await?;
            }
        }
        self.read_response().await
    }
}

impl FtpClient {
    pub async fn connect(
        host: &str,
        port: u16,
        username: &str,
        password: &str,
        use_tls: bool,
        verify_ssl: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let tcp = tokio::time::timeout(timeout, TcpStream::connect((host, port)))
            .await
            .map_err(|_| anyhow!("FTP connect timed out ({}:{})", host, port))??;
        let mut ctrl = FtpControl::Plain(BufReader::new(tcp));
        let (code, msg) = tokio::time::timeout(timeout, ctrl.read_response())
            .await
            .map_err(|_| anyhow!("FTP greeting timed out"))??;
        if code != 220 {
            return Err(anyhow!("unexpected FTP greeting ({}): {}", code, msg));
        }

        if use_tls {
            let (acode, amsg) = ctrl.send_cmd("AUTH TLS").await?;
            if acode != 234 {
                return Err(anyhow!("FTPS AUTH TLS rejected ({}): {}", acode, amsg));
            }
            let plain_tcp = match ctrl {
                FtpControl::Plain(r) => r.into_inner(),
                FtpControl::Tls(_) => unreachable!(),
            };
            let connector = build_tls_connector(verify_ssl)?;
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|_| anyhow!("invalid FTPS server host '{}'", host))?;
            let tls = connector
                .connect(server_name, plain_tcp)
                .await
                .context("FTPS TLS handshake failed")?;
            ctrl = FtpControl::Tls(Box::new(BufReader::new(tls)));
        }

        let user = if username.trim().is_empty() {
            "anonymous"
        } else {
            username.trim()
        };
        let (ucode, umsg) = ctrl.send_cmd(&format!("USER {}", user)).await?;
        if ucode == 331 {
            let (pcode, pmsg) = ctrl.send_cmd(&format!("PASS {}", password)).await?;
            if pcode != 230 {
                return Err(anyhow!("FTP authentication failed ({}): {}", pcode, pmsg));
            }
        } else if ucode != 230 {
            return Err(anyhow!("FTP USER command failed ({}): {}", ucode, umsg));
        }

        if use_tls {
            let _ = ctrl.send_cmd("PBSZ 0").await?;
            let (pcode, pmsg) = ctrl.send_cmd("PROT P").await?;
            if pcode != 200 {
                return Err(anyhow!("FTPS PROT P rejected ({}): {}", pcode, pmsg));
            }
        }

        let (tcode, tmsg) = ctrl.send_cmd("TYPE I").await?;
        if tcode != 200 {
            return Err(anyhow!("FTP TYPE I failed ({}): {}", tcode, tmsg));
        }

        Ok(Self {
            host: host.to_string(),
            use_tls,
            verify_ssl,
            timeout,
            ctrl,
        })
    }

    async fn open_passive_data_stream(&mut self) -> Result<FtpStream> {
        let (host_to_connect, data_port) = match self.ctrl.send_cmd("EPSV").await {
            Ok((229, resp)) => (self.host.clone(), parse_epsv_port(&resp)?),
            _ => {
                let (code, resp) = self.ctrl.send_cmd("PASV").await?;
                if code != 227 {
                    return Err(anyhow!("FTP PASV failed ({}): {}", code, resp));
                }
                let (ip, port) = parse_pasv_addr(&resp)?;
                // Guard against NATed private PASV IPs like 0.0.0.0; fall back to control host
                let connect_host = if ip == "0.0.0.0" {
                    self.host.clone()
                } else {
                    ip
                };
                (connect_host, port)
            }
        };
        let tcp = tokio::time::timeout(
            self.timeout,
            TcpStream::connect((host_to_connect.as_str(), data_port)),
        )
        .await
        .map_err(|_| anyhow!("FTP passive data connection timed out"))??;
        if self.use_tls {
            let connector = build_tls_connector(self.verify_ssl)?;
            let server_name = ServerName::try_from(self.host.clone())
                .map_err(|_| anyhow!("invalid FTPS host '{}'", self.host))?;
            let tls = connector.connect(server_name, tcp).await?;
            Ok(FtpStream::Tls(Box::new(tls)))
        } else {
            Ok(FtpStream::Plain(tcp))
        }
    }

    pub async fn pwd(&mut self) -> Result<String> {
        let (code, msg) = self.ctrl.send_cmd("PWD").await?;
        if code != 257 {
            return Err(anyhow!("FTP PWD failed ({}): {}", code, msg));
        }
        if let (Some(a), Some(b)) = (msg.find('"'), msg.rfind('"')) {
            if b > a {
                return Ok(msg[a + 1..b].to_string());
            }
        }
        Ok("/".to_string())
    }

    pub async fn nlst(&mut self, path: &str) -> Result<Vec<String>> {
        let mut data = self.open_passive_data_stream().await?;
        let cmd = if path.is_empty() {
            "NLST".to_string()
        } else {
            format!("NLST {}", path)
        };
        let (code, msg) = self.ctrl.send_cmd(&cmd).await?;
        if !matches!(code, 125 | 150) {
            return Err(anyhow!("FTP NLST '{}' failed ({}): {}", path, code, msg));
        }
        let raw = data.read_to_end_bounded(32 * 1024 * 1024).await?;
        let (done_code, done_msg) = self.ctrl.read_response().await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!("FTP NLST completion error ({}): {}", done_code, done_msg));
        }
        let text = String::from_utf8_lossy(&raw);
        let mut items = Vec::new();
        for line in text.lines() {
            let t = line.trim();
            if !t.is_empty() && t != "." && t != ".." {
                items.push(t.to_string());
            }
        }
        Ok(items)
    }

    pub async fn list_entries(&mut self, dir: &str) -> Result<Vec<(String, bool)>> {
        // Prefer NLST + CWD probe or LIST parsing: LIST gives `d...` directory markers reliably.
        let mut data = self.open_passive_data_stream().await?;
        let cmd = if dir.is_empty() {
            "LIST".to_string()
        } else {
            format!("LIST {}", dir)
        };
        let (code, _) = self.ctrl.send_cmd(&cmd).await?;
        if !matches!(code, 125 | 150) {
            // Fall back to NLST if server disables LIST
            let names = self.nlst(dir).await?;
            return Ok(names.into_iter().map(|n| (n, false)).collect());
        }
        let raw = data.read_to_end_bounded(32 * 1024 * 1024).await?;
        let _ = self.ctrl.read_response().await;
        let text = String::from_utf8_lossy(&raw);
        let mut out = Vec::new();
        for line in text.lines() {
            let t = line.trim();
            if t.is_empty() || t.starts_with("total ") {
                continue;
            }
            // Standard Unix `ls -l` format: `drwxr-xr-x 2 user grp 4096 Jan 01 00:00 name`
            let is_dir = t.starts_with('d');
            let parts: Vec<&str> = t.splitn(9, char::is_whitespace).filter(|s| !s.is_empty()).collect();
            let name = if parts.len() >= 9 {
                parts[8].trim()
            } else {
                // Fallback for simple filename-only responses
                t.rsplit_once(' ').map(|(_, tail)| tail.trim()).unwrap_or(t)
            };
            if !name.is_empty() && name != "." && name != ".." {
                out.push((name.to_string(), is_dir));
            }
        }
        Ok(out)
    }

    pub async fn retr(&mut self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let mut data = self.open_passive_data_stream().await?;
        let (code, msg) = self.ctrl.send_cmd(&format!("RETR {}", path)).await?;
        if !matches!(code, 125 | 150) {
            return Err(anyhow!("FTP RETR '{}' failed ({}): {}", path, code, msg));
        }
        let bytes = data.read_to_end_bounded(max_bytes).await?;
        let (done_code, done_msg) = self.ctrl.read_response().await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!("FTP RETR completion error ({}): {}", done_code, done_msg));
        }
        Ok(bytes)
    }

    pub async fn stor(&mut self, path: &str, payload: &[u8]) -> Result<()> {
        let mut data = self.open_passive_data_stream().await?;
        let (code, msg) = self.ctrl.send_cmd(&format!("STOR {}", path)).await?;
        if !matches!(code, 125 | 150) {
            return Err(anyhow!("FTP STOR '{}' failed ({}): {}", path, code, msg));
        }
        data.write_all_flush(payload).await?;
        data.shutdown_clean().await;
        drop(data);
        let (done_code, done_msg) = self.ctrl.read_response().await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!("FTP STOR completion error ({}): {}", done_code, done_msg));
        }
        Ok(())
    }

    pub async fn mkdir_all(&mut self, dir: &str) -> Result<()> {
        let mut cur = String::new();
        for seg in dir.split('/').filter(|s| !s.is_empty()) {
            cur.push('/');
            cur.push_str(seg);
            let _ = self.ctrl.send_cmd(&format!("MKD {}", cur)).await;
        }
        Ok(())
    }

    pub async fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        let (c1, m1) = self.ctrl.send_cmd(&format!("RNFR {}", from)).await?;
        if c1 != 350 {
            return Err(anyhow!("FTP RNFR '{}' failed ({}): {}", from, c1, m1));
        }
        let (c2, m2) = self.ctrl.send_cmd(&format!("RNTO {}", to)).await?;
        if c2 != 250 {
            return Err(anyhow!("FTP RNTO '{}' failed ({}): {}", to, c2, m2));
        }
        Ok(())
    }

    pub async fn delete_file(&mut self, path: &str) -> Result<()> {
        let (code, msg) = self.ctrl.send_cmd(&format!("DELE {}", path)).await?;
        if code != 250 && code != 550 {
            return Err(anyhow!("FTP DELE '{}' failed ({}): {}", path, code, msg));
        }
        Ok(())
    }

    pub async fn quit(mut self) {
        let _ = self.ctrl.send_cmd("QUIT").await;
    }
}
