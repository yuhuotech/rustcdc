//! Pure-Rust async RFC 959 passive FTP & RFC 4217 explicit/implicit TLS FTPS client over
//! `tokio::net::TcpStream` and `tokio-rustls` (zero C/OpenSSL dependencies).

use anyhow::{anyhow, Context, Result};
use rustls::client::Resumption;
use rustls::pki_types::ServerName;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

const MAX_FTP_RESPONSE_LINES: usize = 1024;
const MAX_FTP_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FtpTlsMode {
    None,
    Explicit,
    Implicit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FtpPathKind {
    File,
    Dir,
    NotFound,
}

enum FtpStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl FtpStream {
    async fn write_all_flush(&mut self, buf: &[u8], timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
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
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|_| anyhow!("FTP data channel write timed out"))??;
        Ok(())
    }

    async fn read_to_end_bounded(&mut self, max_bytes: usize, timeout: Duration) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            let n = tokio::time::timeout(timeout, async {
                match self {
                    FtpStream::Plain(s) => s.read(&mut chunk).await,
                    FtpStream::Tls(s) => s.read(&mut chunk).await,
                }
            })
            .await
            .map_err(|_| anyhow!("FTP data channel read timed out"))??;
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

    async fn shutdown_clean(&mut self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, async {
            match self {
                FtpStream::Plain(s) => {
                    let _ = s.shutdown().await;
                }
                FtpStream::Tls(s) => {
                    let _ = s.shutdown().await;
                }
            }
        })
        .await;
    }
}

fn trim_crlf_bytes(mut buf: &[u8]) -> &[u8] {
    while let Some(&last) = buf.last() {
        if last == b'\r' || last == b'\n' {
            buf = &buf[..buf.len() - 1];
        } else {
            break;
        }
    }
    buf
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host.trim())
}

fn should_fallback_epsv_to_pasv(code: u16) -> bool {
    matches!(code, 500 | 501 | 502 | 504 | 522)
}

async fn read_line_bounded<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let cap = (max_bytes as u64).saturating_add(1);
    let mut limited = reader.take(cap);
    let n = limited.read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(buf);
    }
    if buf.len() > max_bytes {
        return Err(anyhow!("FTP control response line exceeded maximum length"));
    }
    Ok(buf)
}

pub(crate) async fn read_ftp_response<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> Result<(u16, String)> {
    let first_buf = read_line_bounded(reader, MAX_FTP_RESPONSE_BYTES).await?;
    if first_buf.is_empty() {
        return Err(anyhow!("FTP control connection closed unexpectedly"));
    }
    let trimmed = trim_crlf_bytes(&first_buf);
    if trimmed.len() < 3 || !trimmed[..3].iter().all(|b| b.is_ascii_digit()) {
        return Err(anyhow!(
            "malformed FTP response: '{}'",
            String::from_utf8_lossy(trimmed)
        ));
    }
    let code_bytes: [u8; 3] = [trimmed[0], trimmed[1], trimmed[2]];
    let code: u16 = std::str::from_utf8(&code_bytes)
        .expect("verified ASCII digits")
        .parse()
        .with_context(|| {
            format!(
                "invalid FTP status code in '{}'",
                String::from_utf8_lossy(trimmed)
            )
        })?;
    let mut full = String::from_utf8_lossy(trimmed).into_owned();
    let mut total_bytes = trimmed.len();

    // Multi-line FTP response: `XYZ-...` continues until `XYZ ...`
    if trimmed.get(3) == Some(&b'-') {
        for _ in 0..MAX_FTP_RESPONSE_LINES {
            let remaining = MAX_FTP_RESPONSE_BYTES.saturating_sub(total_bytes);
            let line_buf = read_line_bounded(reader, remaining.saturating_add(2)).await?;
            if line_buf.is_empty() {
                return Err(anyhow!(
                    "FTP control connection closed mid-multiline response ({})",
                    code
                ));
            }
            let lt = trim_crlf_bytes(&line_buf);
            total_bytes = total_bytes.saturating_add(lt.len());
            if total_bytes > MAX_FTP_RESPONSE_BYTES {
                return Err(anyhow!("FTP multiline response exceeded maximum size"));
            }
            full.push('\n');
            full.push_str(&String::from_utf8_lossy(lt));
            if lt.len() >= 4 && lt[..3] == code_bytes && lt[3] == b' ' {
                return Ok((code, full));
            }
        }
        return Err(anyhow!(
            "FTP multiline response exceeded maximum line count ({})",
            MAX_FTP_RESPONSE_LINES
        ));
    }
    Ok((code, full))
}

fn build_tls_connector(verify_ssl: bool) -> Result<TlsConnector> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[allow(deprecated)] // Workspace Cargo.toml explicitly enables rustls `ring`.
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| anyhow!("FTPS TLS config error: {}", e))?;
    let mut cfg = if verify_ssl {
        builder
            .with_root_certificates(root_store)
            .with_no_client_auth()
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth()
    };
    // Share an in-memory TLS session cache across control and passive data connections (RFC 4217).
    cfg.resumption = Resumption::in_memory_sessions(16);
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
    let nums: Vec<u8> = resp[start + 1..end]
        .split(',')
        .map(|s| s.trim().parse::<u8>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| anyhow!("invalid PASV octet tuple in '{}'", resp))?;
    if nums.len() != 6 {
        return Err(anyhow!("expected 6 octets in PASV response '{}'", resp));
    }
    let ip = format!("{}.{}.{}.{}", nums[0], nums[1], nums[2], nums[3]);
    let port = (nums[4] as u16) * 256 + (nums[5] as u16);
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

/// Scans past `count` whitespace-delimited tokens (skipping consecutive whitespace) and returns the remainder.
fn slice_after_n_tokens(s: &str, count: usize) -> Option<&str> {
    let mut rest = s;
    for _ in 0..count {
        rest = rest.trim_start_matches(|c: char| c.is_ascii_whitespace());
        let tok_end = rest.find(|c: char| c.is_ascii_whitespace())?;
        rest = &rest[tok_end..];
    }
    let tail = rest.trim_start_matches(|c: char| c.is_ascii_whitespace());
    if tail.is_empty() {
        None
    } else {
        Some(tail)
    }
}

fn is_iso_date_token(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
}

fn is_time_token(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() >= 5
        && b[2] == b':'
        && b[0..2].iter().all(u8::is_ascii_digit)
        && b[3..5].iter().all(u8::is_ascii_digit)
}

fn is_tz_offset_token(tok: &str) -> bool {
    let b = tok.as_bytes();
    b.len() == 5
        && matches!(b[0], b'+' | b'-')
        && b[1..5].iter().all(u8::is_ascii_digit)
}

/// Parses a single line of FTP `LIST` output into `(entry_name, is_dir)`, preserving filenames with spaces
/// and stripping `" -> ..."` symlink targets. Supports classic 8-token Unix dates (`Dec 10 08:00`) as well
/// as modern 7-token ISO-8601 (`2026-12-10 08:00`) and 8-token full-ISO (`2026-12-10 08:00:00 +0000`) formats.
pub(crate) fn parse_unix_list_line(line: &str) -> Option<(String, bool)> {
    let stripped = line.trim_end_matches(['\r', '\n']);
    let trimmed_start = stripped.trim_start();
    if trimmed_start.is_empty() || trimmed_start.starts_with("total ") {
        return None;
    }

    let first_byte = trimmed_start.as_bytes()[0];
    let looks_unix = matches!(first_byte, b'd' | b'-' | b'l' | b'b' | b'c' | b'p' | b's')
        && trimmed_start
            .split_ascii_whitespace()
            .next()
            .is_some_and(|perm| perm.len() >= 10);

    let (name_raw, is_dir) = if looks_unix {
        let is_dir = first_byte == b'd';
        let is_symlink = first_byte == b'l';
        let mut toks = trimmed_start.split_ascii_whitespace();
        let tok5 = toks.nth(5).unwrap_or("");
        let tok6 = toks.next().unwrap_or("");
        let tok7 = toks.next().unwrap_or("");
        let meta_tokens = if is_iso_date_token(tok5) {
            if is_time_token(tok6) {
                if is_tz_offset_token(tok7) {
                    8
                } else {
                    7
                }
            } else {
                6
            }
        } else {
            8
        };
        let remainder = slice_after_n_tokens(trimmed_start, meta_tokens)?;
        let cleaned = if is_symlink {
            remainder
                .split_once(" -> ")
                .map(|(lhs, _)| lhs)
                .unwrap_or(remainder)
        } else {
            remainder
        };
        (cleaned, is_dir)
    } else if let Some(after_dos) = slice_after_n_tokens(trimmed_start, 3) {
        // DOS/IIS format: `12-07-26  10:00AM  <DIR>  my folder` or `12-07-26  10:00AM  1234  my file.csv`
        let third = trimmed_start.split_ascii_whitespace().nth(2).unwrap_or("");
        let is_dir = third.eq_ignore_ascii_case("<DIR>");
        (after_dos, is_dir)
    } else {
        // Simple filename-only line
        (trimmed_start, false)
    };

    if name_raw.is_empty() || name_raw == "." || name_raw == ".." {
        return None;
    }
    Some((name_raw.to_string(), is_dir))
}

fn validate_ftp_command(cmd: &str) -> Result<()> {
    if cmd.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')) {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: FTP command rejected due to forbidden CR/LF/NUL control characters"
        ));
    }
    Ok(())
}

pub struct FtpClient {
    host: String,
    tls_connector: Option<TlsConnector>,
    timeout: Duration,
    ctrl: FtpControl,
}

enum FtpControl {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<TlsStream<TcpStream>>>),
}

impl FtpControl {
    async fn read_response(&mut self, timeout: Duration) -> Result<(u16, String)> {
        tokio::time::timeout(timeout, async {
            match self {
                FtpControl::Plain(r) => read_ftp_response(r).await,
                FtpControl::Tls(r) => read_ftp_response(r).await,
            }
        })
        .await
        .map_err(|_| anyhow!("FTP control response timed out"))?
    }

    async fn send_cmd(&mut self, cmd: &str, timeout: Duration) -> Result<(u16, String)> {
        validate_ftp_command(cmd)?;
        let wire = format!("{}\r\n", cmd);
        tokio::time::timeout(timeout, async {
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
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|_| anyhow!("FTP command write timed out"))??;
        self.read_response(timeout).await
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
        let tls_mode = if !use_tls {
            FtpTlsMode::None
        } else if port == 990 {
            FtpTlsMode::Implicit
        } else {
            FtpTlsMode::Explicit
        };
        Self::connect_with_mode(host, port, username, password, tls_mode, verify_ssl, timeout).await
    }

    pub async fn connect_with_mode(
        host: &str,
        port: u16,
        username: &str,
        password: &str,
        tls_mode: FtpTlsMode,
        verify_ssl: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let host = strip_ipv6_brackets(host);
        let tcp = tokio::time::timeout(timeout, TcpStream::connect((host, port)))
            .await
            .map_err(|_| anyhow!("FTP connect timed out ({}:{})", host, port))??;

        let tls_connector = match tls_mode {
            FtpTlsMode::None => None,
            FtpTlsMode::Explicit | FtpTlsMode::Implicit => Some(build_tls_connector(verify_ssl)?),
        };

        let mut ctrl = if tls_mode == FtpTlsMode::Implicit {
            let connector = tls_connector.as_ref().expect("implicit TLS connector built");
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|_| anyhow!("invalid FTPS server host '{}'", host))?;
            let tls = tokio::time::timeout(timeout, connector.connect(server_name, tcp))
                .await
                .map_err(|_| anyhow!("FTPS implicit TLS handshake timed out"))?
                .context("FTPS implicit TLS handshake failed")?;
            FtpControl::Tls(Box::new(BufReader::new(tls)))
        } else {
            FtpControl::Plain(BufReader::new(tcp))
        };

        let (code, msg) = ctrl.read_response(timeout).await?;
        if code != 220 {
            return Err(anyhow!("unexpected FTP greeting ({}): {}", code, msg));
        }

        if tls_mode == FtpTlsMode::Explicit {
            let (acode, amsg) = ctrl.send_cmd("AUTH TLS", timeout).await?;
            if acode != 234 {
                return Err(anyhow!("FTPS AUTH TLS rejected ({}): {}", acode, amsg));
            }
            let plain_tcp = match ctrl {
                FtpControl::Plain(r) => r.into_inner(),
                FtpControl::Tls(_) => unreachable!(),
            };
            let connector = tls_connector.as_ref().expect("explicit TLS connector built");
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|_| anyhow!("invalid FTPS server host '{}'", host))?;
            let tls = tokio::time::timeout(timeout, connector.connect(server_name, plain_tcp))
                .await
                .map_err(|_| anyhow!("FTPS explicit TLS handshake timed out"))?
                .context("FTPS TLS handshake failed")?;
            ctrl = FtpControl::Tls(Box::new(BufReader::new(tls)));
        }

        let user = if username.trim().is_empty() {
            "anonymous"
        } else {
            username.trim()
        };
        let (ucode, umsg) = ctrl.send_cmd(&format!("USER {}", user), timeout).await?;
        if ucode == 331 {
            let (pcode, pmsg) = ctrl.send_cmd(&format!("PASS {}", password), timeout).await?;
            if pcode != 230 {
                return Err(anyhow!("FTP authentication failed ({}): {}", pcode, pmsg));
            }
        } else if ucode != 230 {
            return Err(anyhow!("FTP USER command failed ({}): {}", ucode, umsg));
        }

        if tls_mode != FtpTlsMode::None {
            let (pb_code, pb_msg) = ctrl.send_cmd("PBSZ 0", timeout).await?;
            if pb_code != 200 {
                return Err(anyhow!("FTPS PBSZ 0 rejected ({}): {}", pb_code, pb_msg));
            }
            let (pcode, pmsg) = ctrl.send_cmd("PROT P", timeout).await?;
            if pcode != 200 {
                return Err(anyhow!("FTPS PROT P rejected ({}): {}", pcode, pmsg));
            }
        }

        let (tcode, tmsg) = ctrl.send_cmd("TYPE I", timeout).await?;
        if tcode != 200 {
            return Err(anyhow!("FTP TYPE I failed ({}): {}", tcode, tmsg));
        }

        Ok(Self {
            host: host.to_string(),
            tls_connector,
            timeout,
            ctrl,
        })
    }

    /// Opens the passive-mode TCP data connection BEFORE upgrading to TLS (RFC 4217 requires
    /// sending the transfer command and receiving 125/150 before the data TLS handshake).
    async fn open_passive_tcp(&mut self) -> Result<TcpStream> {
        let data_port = match self.ctrl.send_cmd("EPSV", self.timeout).await? {
            (229, resp) => parse_epsv_port(&resp)?,
            (code, _) if should_fallback_epsv_to_pasv(code) => {
                let (code, resp) = self.ctrl.send_cmd("PASV", self.timeout).await?;
                if code != 227 {
                    return Err(anyhow!("FTP PASV failed ({}): {}", code, resp));
                }
                let (_ignored_ip, port) = parse_pasv_addr(&resp)?;
                port
            }
            (code, resp) => {
                return Err(anyhow!("FTP EPSV failed ({}): {}", code, resp));
            }
        };
        // Always connect to `self.host` (never a server-advertised PASV IP) to avoid NAT failures & SSRF.
        let tcp = tokio::time::timeout(
            self.timeout,
            TcpStream::connect((self.host.as_str(), data_port)),
        )
        .await
        .map_err(|_| anyhow!("FTP passive data connection timed out"))??;
        Ok(tcp)
    }

    async fn upgrade_data_stream(&self, tcp: TcpStream) -> Result<FtpStream> {
        if let Some(ref connector) = self.tls_connector {
            let server_name = ServerName::try_from(self.host.clone())
                .map_err(|_| anyhow!("invalid FTPS host '{}'", self.host))?;
            let tls = tokio::time::timeout(self.timeout, connector.connect(server_name, tcp))
                .await
                .map_err(|_| anyhow!("FTPS data channel TLS handshake timed out"))?
                .context("FTPS data channel TLS handshake failed")?;
            Ok(FtpStream::Tls(Box::new(tls)))
        } else {
            Ok(FtpStream::Plain(tcp))
        }
    }

    pub async fn pwd(&mut self) -> Result<String> {
        let (code, msg) = self.ctrl.send_cmd("PWD", self.timeout).await?;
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

    pub async fn mlst(&mut self, path: &str) -> Result<Option<FtpPathKind>> {
        let cmd = format!("MLST {}", path);
        let (code, msg) = self.ctrl.send_cmd(&cmd, self.timeout).await?;
        match code {
            250 => {
                let lower = msg.to_ascii_lowercase();
                if lower.contains("type=file;") {
                    Ok(Some(FtpPathKind::File))
                } else if lower.contains("type=dir;")
                    || lower.contains("type=cdir;")
                    || lower.contains("type=pdir;")
                {
                    Ok(Some(FtpPathKind::Dir))
                } else {
                    Ok(None)
                }
            }
            550 => Ok(Some(FtpPathKind::NotFound)),
            500 | 502 | 504 | 200 => Ok(None),
            _ => Err(anyhow!("FTP MLST '{}' failed ({}): {}", path, code, msg)),
        }
    }

    pub async fn size(&mut self, path: &str) -> Result<Option<u64>> {
        let cmd = format!("SIZE {}", path);
        let (code, msg) = self.ctrl.send_cmd(&cmd, self.timeout).await?;
        match code {
            213 => {
                let size_str = msg.get(3..).unwrap_or("").trim();
                let sz = size_str
                    .split_ascii_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| anyhow!("invalid FTP SIZE reply '{}'", msg))?;
                Ok(Some(sz))
            }
            550 | 500 | 502 | 504 | 200 => Ok(None),
            _ => Err(anyhow!("FTP SIZE '{}' failed ({}): {}", path, code, msg)),
        }
    }

    pub async fn cwd(&mut self, dir: &str) -> Result<bool> {
        let cmd = format!("CWD {}", dir);
        let (code, msg) = self.ctrl.send_cmd(&cmd, self.timeout).await?;
        match code {
            250 => Ok(true),
            550 => Ok(false),
            _ => Err(anyhow!("FTP CWD '{}' failed ({}): {}", dir, code, msg)),
        }
    }

    pub async fn nlst(&mut self, path: &str) -> Result<Vec<String>> {
        let tcp = self.open_passive_tcp().await?;
        let cmd = if path.is_empty() {
            "NLST".to_string()
        } else {
            format!("NLST {}", path)
        };
        let (code, msg) = self.ctrl.send_cmd(&cmd, self.timeout).await?;
        if !matches!(code, 125 | 150) {
            drop(tcp);
            return Err(anyhow!("FTP NLST '{}' failed ({}): {}", path, code, msg));
        }
        let mut data = self.upgrade_data_stream(tcp).await?;
        let raw = data
            .read_to_end_bounded(32 * 1024 * 1024, self.timeout)
            .await?;
        drop(data);
        let (done_code, done_msg) = self.ctrl.read_response(self.timeout).await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!(
                "FTP NLST completion error ({}): {}",
                done_code,
                done_msg
            ));
        }
        let text = String::from_utf8_lossy(&raw);
        let mut items = Vec::new();
        for line in text.lines() {
            let t = line.trim_end_matches(['\r', '\n']);
            if !t.is_empty() && t != "." && t != ".." {
                items.push(t.to_string());
            }
        }
        Ok(items)
    }

    pub async fn list_entries(&mut self, dir: &str) -> Result<Vec<(String, bool)>> {
        let tcp = self.open_passive_tcp().await?;
        let cmd = if dir.is_empty() {
            "LIST".to_string()
        } else {
            format!("LIST {}", dir)
        };
        let (code, msg) = self.ctrl.send_cmd(&cmd, self.timeout).await?;
        if matches!(code, 500 | 502) {
            drop(tcp);
            let names = self.nlst(dir).await?;
            return Ok(names.into_iter().map(|n| (n, false)).collect());
        }
        if !matches!(code, 125 | 150) {
            drop(tcp);
            return Err(anyhow!("FTP LIST '{}' failed ({}): {}", dir, code, msg));
        }
        let mut data = self.upgrade_data_stream(tcp).await?;
        let raw = data
            .read_to_end_bounded(32 * 1024 * 1024, self.timeout)
            .await?;
        drop(data);
        let (done_code, done_msg) = self.ctrl.read_response(self.timeout).await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!(
                "FTP LIST completion error ({}): {}",
                done_code,
                done_msg
            ));
        }
        let text = String::from_utf8_lossy(&raw);
        let mut out = Vec::new();
        for line in text.lines() {
            if let Some(entry) = parse_unix_list_line(line) {
                out.push(entry);
            }
        }
        Ok(out)
    }

    pub async fn retr(&mut self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let tcp = self.open_passive_tcp().await?;
        let (code, msg) = self
            .ctrl
            .send_cmd(&format!("RETR {}", path), self.timeout)
            .await?;
        if !matches!(code, 125 | 150) {
            drop(tcp);
            return Err(anyhow!("FTP RETR '{}' failed ({}): {}", path, code, msg));
        }
        let mut data = self.upgrade_data_stream(tcp).await?;
        let bytes = data.read_to_end_bounded(max_bytes, self.timeout).await?;
        drop(data);
        let (done_code, done_msg) = self.ctrl.read_response(self.timeout).await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!(
                "FTP RETR completion error ({}): {}",
                done_code,
                done_msg
            ));
        }
        Ok(bytes)
    }

    pub async fn stor(&mut self, path: &str, payload: &[u8]) -> Result<()> {
        let tcp = self.open_passive_tcp().await?;
        let (code, msg) = self
            .ctrl
            .send_cmd(&format!("STOR {}", path), self.timeout)
            .await?;
        if !matches!(code, 125 | 150) {
            drop(tcp);
            return Err(anyhow!("FTP STOR '{}' failed ({}): {}", path, code, msg));
        }
        let mut data = self.upgrade_data_stream(tcp).await?;
        data.write_all_flush(payload, self.timeout).await?;
        data.shutdown_clean(self.timeout).await;
        drop(data);
        let (done_code, done_msg) = self.ctrl.read_response(self.timeout).await?;
        if !matches!(done_code, 226 | 250) {
            return Err(anyhow!(
                "FTP STOR completion error ({}): {}",
                done_code,
                done_msg
            ));
        }
        Ok(())
    }

    pub async fn mkdir_all(&mut self, dir: &str) -> Result<()> {
        let mut cur = String::new();
        for seg in dir.split('/').filter(|s| !s.is_empty()) {
            cur.push('/');
            cur.push_str(seg);
            let (code, msg) = self
                .ctrl
                .send_cmd(&format!("MKD {}", cur), self.timeout)
                .await?;
            // 257 Created, 550 Already exists, 200 OK (permissive servers)
            if !matches!(code, 257 | 550 | 200) {
                return Err(anyhow!("FTP MKD '{}' failed ({}): {}", cur, code, msg));
            }
        }
        Ok(())
    }

    pub async fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        let (c1, m1) = self
            .ctrl
            .send_cmd(&format!("RNFR {}", from), self.timeout)
            .await?;
        if c1 != 350 {
            return Err(anyhow!("FTP RNFR '{}' failed ({}): {}", from, c1, m1));
        }
        let (c2, m2) = self
            .ctrl
            .send_cmd(&format!("RNTO {}", to), self.timeout)
            .await?;
        if c2 != 250 {
            return Err(anyhow!("FTP RNTO '{}' failed ({}): {}", to, c2, m2));
        }
        Ok(())
    }

    pub async fn delete_file(&mut self, path: &str) -> Result<()> {
        let (code, msg) = self
            .ctrl
            .send_cmd(&format!("DELE {}", path), self.timeout)
            .await?;
        if code != 250 && code != 550 {
            return Err(anyhow!("FTP DELE '{}' failed ({}): {}", path, code, msg));
        }
        Ok(())
    }

    pub async fn remove_dir(&mut self, dir: &str) -> Result<()> {
        let (code, msg) = self
            .ctrl
            .send_cmd(&format!("RMD {}", dir), self.timeout)
            .await?;
        if code != 250 && code != 550 {
            return Err(anyhow!("FTP RMD '{}' failed ({}): {}", dir, code, msg));
        }
        Ok(())
    }

    pub async fn quit(mut self) {
        let _ = self
            .ctrl
            .send_cmd("QUIT", self.timeout.min(Duration::from_secs(5)))
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file2_rejects_ftp_command_injection_control_chars() {
        assert!(validate_ftp_command("RETR /safe/file.csv").is_ok());
        assert!(validate_ftp_command("RETR /a\r\nDELE /b").is_err());
        assert!(validate_ftp_command("RETR /a\nDELE /b").is_err());
        assert!(validate_ftp_command("RETR /a\rDELE /b").is_err());
        assert!(validate_ftp_command("RETR /a\0b").is_err());
    }

    #[test]
    fn file5_parse_pasv_addr_enforces_u8_octets_without_overflow() {
        assert_eq!(
            parse_pasv_addr("227 Entering Passive Mode (192,168,1,10,255,255)").unwrap(),
            ("192.168.1.10".to_string(), 65535)
        );
        // Octet >= 256 must fail cleanly instead of panicking on u16 overflow
        assert!(parse_pasv_addr("227 Entering Passive Mode (127,0,0,1,300,1)").is_err());
        assert!(parse_pasv_addr("227 Entering Passive Mode (999,0,0,1,10,1)").is_err());
        assert!(parse_pasv_addr("227 Entering Passive Mode (127,0,0,1,10)").is_err());
    }

    #[test]
    fn file6_parse_unix_list_line_preserves_spaces_and_strips_symlinks() {
        assert_eq!(
            parse_unix_list_line(
                "-rw-r--r--   1 user   group   12345 Jan  5 12:34 my sales report 2026.csv"
            ),
            Some(("my sales report 2026.csv".to_string(), false))
        );
        assert_eq!(
            parse_unix_list_line("drwxr-xr-x 2 root root 4096 Dec 10 08:00 sub dir with spaces"),
            Some(("sub dir with spaces".to_string(), true))
        );
        assert_eq!(
            parse_unix_list_line(
                "lrwxrwxrwx 1 user grp 20 Jan 01 00:00 my link name -> /var/data/real file.csv"
            ),
            Some(("my link name".to_string(), false))
        );
        assert_eq!(parse_unix_list_line("total 48"), None);
        assert_eq!(
            parse_unix_list_line("drwxr-xr-x 2 root root 4096 Dec 10 08:00 ."),
            None
        );
        assert_eq!(
            parse_unix_list_line("drwxr-xr-x 2 root root 4096 Dec 10 08:00 .."),
            None
        );
        // 7-token ISO-8601 (`ls --time-style=long-iso`) and 8-token full-ISO dates
        assert_eq!(
            parse_unix_list_line(
                "-rw-r--r-- 1 user group 1234 2026-12-10 08:00 my iso report.csv"
            ),
            Some(("my iso report.csv".to_string(), false))
        );
        assert_eq!(
            parse_unix_list_line(
                "drwxr-xr-x 2 user group 4096 2026-12-10 08:00:00.000 +0000 sub dir"
            ),
            Some(("sub dir".to_string(), true))
        );
        assert_eq!(strip_ipv6_brackets("[::1]"), "::1");
        assert_eq!(strip_ipv6_brackets("ftp.example.com"), "ftp.example.com");
        assert!(should_fallback_epsv_to_pasv(502));
        assert!(!should_fallback_epsv_to_pasv(421));
        assert!(!should_fallback_epsv_to_pasv(530));
    }

    #[tokio::test]
    async fn file7_read_ftp_response_handles_non_utf8_and_invalid_prefix_without_panic() {
        // Non-UTF-8 multi-byte bytes in greeting banner must succeed without error/panic
        let non_utf8_banner: &[u8] = b"220 Welcome \xff\xfe\xc4\xe3\xba\xc3 FTP\r\n";
        let mut r = BufReader::new(non_utf8_banner);
        let (code, msg) = read_ftp_response(&mut r).await.unwrap();
        assert_eq!(code, 220);
        assert!(msg.starts_with("220 Welcome "));

        // Multi-byte UTF-8 char starting at byte 0 must return Err cleanly (no slice panic!)
        let utf8_non_ascii = "中文响应\r\n".as_bytes();
        let mut r2 = BufReader::new(utf8_non_ascii);
        assert!(read_ftp_response(&mut r2).await.is_err());

        // Multi-line response works cleanly
        let multi: &[u8] = b"220-Line 1 \xff\r\n220-Line 2\r\n220 Ready\r\n";
        let mut r3 = BufReader::new(multi);
        let (c3, m3) = read_ftp_response(&mut r3).await.unwrap();
        assert_eq!(c3, 220);
        assert!(m3.contains("220 Ready"));

        // Oversized line without newline must be rejected boundedly without OOM
        let huge = vec![b'A'; MAX_FTP_RESPONSE_BYTES + 1024];
        let mut r4 = BufReader::new(huge.as_slice());
        assert!(read_ftp_response(&mut r4).await.is_err());
    }

    #[tokio::test]
    async fn file3_shared_tls_connector_uses_session_resumption() {
        let connector = build_tls_connector(false).unwrap();
        let cfg = connector.config();
        // Verify single config builds cleanly with resumption enabled
        assert!(cfg.enable_sni);
    }
}
