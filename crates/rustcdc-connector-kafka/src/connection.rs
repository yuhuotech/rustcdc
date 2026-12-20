use crate::config::{format_host_port, CLIENT_ID};
use crate::protocol::{
    self, build_fetch_body_versioned, build_list_offsets_body_versioned,
    build_metadata_request_body_versioned, build_produce_v3_body, build_request_frame,
    negotiate_api_versions, parse_api_versions_v0_response, parse_fetch_response_versioned,
    parse_list_offsets_response_versioned, parse_metadata_response_versioned,
    parse_produce_v3_response, read_kafka_nullable_bytes, read_kafka_nullable_string, try_get_i16,
    write_kafka_bytes, write_kafka_string, ClusterMetadata, KafkaProtocolError,
    NegotiatedApiVersions,
};
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use bytes::BytesMut;
use hmac::{Hmac, Mac};
use rand::RngCore;
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256, Sha512};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tracing::debug;

enum KafkaTransport {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl KafkaTransport {
    fn is_healthy_for_reuse(&self) -> bool {
        match self {
            Self::Plain(tcp) => {
                if !matches!(tcp.take_error(), Ok(None)) {
                    return false;
                }
                let mut probe = [0u8; 1];
                matches!(
                    tcp.try_read(&mut probe),
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock
                )
            }
            Self::Tls(tls) => {
                let (tcp, _) = tls.get_ref();
                matches!(tcp.take_error(), Ok(None))
            }
        }
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> Result<()> {
        match self {
            Self::Plain(s) => s.read_exact(buf).await?,
            Self::Tls(s) => s.read_exact(buf).await?,
        };
        Ok(())
    }

    async fn write_all(&mut self, buf: &[u8]) -> Result<()> {
        match self {
            Self::Plain(s) => s.write_all(buf).await?,
            Self::Tls(s) => s.write_all(buf).await?,
        };
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        match self {
            Self::Plain(s) => s.flush().await?,
            Self::Tls(s) => s.flush().await?,
        };
        Ok(())
    }
}

pub(crate) struct KafkaConn {
    stream: KafkaTransport,
    next_corr_id: AtomicI32,
    timeout: Duration,
    pub(crate) api_versions: NegotiatedApiVersions,
}

#[derive(Debug)]
struct NoCertVerifier;

impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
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

impl KafkaConn {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn connect(
        host: &str,
        port: u16,
        use_tls: bool,
        verify_ssl: bool,
        sasl_mechanism: Option<&str>,
        username: &str,
        password: &str,
        connect_timeout: Duration,
        rpc_timeout: Duration,
    ) -> Result<Self> {
        let addr = format_host_port(host, port);
        let tcp = tokio::time::timeout(connect_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| anyhow!("Kafka TCP connect timed out: {}", addr))?
            .with_context(|| format!("Kafka TCP connect failed: {}", addr))?;
        let _ = tcp.set_nodelay(true);

        let stream = if use_tls {
            #[allow(deprecated)] // Workspace Cargo.toml explicitly enables rustls `ring`.
            let provider = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
            let builder = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| anyhow!("Kafka TLS config error: {}", e))?;
            let cfg = if verify_ssl {
                let mut roots = rustls::RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                builder
                    .with_root_certificates(roots)
                    .with_no_client_auth()
            } else {
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
                    .with_no_client_auth()
            };
            let connector = TlsConnector::from(Arc::new(cfg));
            let sni_host = host
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            let sni = ServerName::try_from(sni_host)
                .map_err(|_| anyhow!("invalid TLS SNI host: {}", host))?;
            let tls_stream = tokio::time::timeout(connect_timeout, connector.connect(sni, tcp))
                .await
                .map_err(|_| anyhow!("Kafka TLS handshake timed out: {}", addr))?
                .with_context(|| format!("Kafka TLS handshake failed: {}", addr))?;
            KafkaTransport::Tls(Box::new(tls_stream))
        } else {
            KafkaTransport::Plain(tcp)
        };

        let mut conn = Self {
            stream,
            next_corr_id: AtomicI32::new(1),
            timeout: rpc_timeout,
            api_versions: NegotiatedApiVersions::default(),
        };

        if let Some(mech) = sasl_mechanism.map(str::trim).filter(|s| !s.is_empty()) {
            conn.authenticate_sasl(mech, username, password).await?;
        }
        conn.probe_api_versions().await?;
        Ok(conn)
    }

    pub(crate) fn is_healthy_for_reuse(&self) -> bool {
        self.stream.is_healthy_for_reuse()
    }

    /// Probes broker `ApiVersions (key=18, v0)` to negotiate Kafka 4.0+ compatible versions.
    /// Propagates transport/timeout/EOF errors so a dead or desynchronized stream is never returned;
    /// falls back to legacy defaults only when a valid protocol frame arrives with
    /// `error_code == 35` (UNSUPPORTED_VERSION) or an empty version map.
    async fn probe_api_versions(&mut self) -> Result<()> {
        let resp = self.rpc(18, 0, &[]).await?;
        match parse_api_versions_v0_response(&resp) {
            Ok(ranges) if !ranges.is_empty() => {
                self.api_versions = negotiate_api_versions(&ranges);
                debug!("Kafka negotiated API versions: {:?}", self.api_versions);
                Ok(())
            }
            Ok(_) => {
                debug!("Kafka ApiVersions returned empty map; using default versions");
                Ok(())
            }
            Err(e) => {
                if e.downcast_ref::<KafkaProtocolError>()
                    .is_some_and(|pe| pe.error_code == 35)
                {
                    debug!(
                        "Kafka ApiVersions v0 unsupported (error_code=35); falling back to default versions"
                    );
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn rpc(&mut self, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>> {
        let corr_id = self.next_corr_id.fetch_add(1, Ordering::Relaxed);
        let frame = build_request_frame(api_key, api_version, corr_id, CLIENT_ID, body);
        tokio::time::timeout(self.timeout, async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await?;
            let mut len_buf = [0u8; 4];
            self.stream.read_exact(&mut len_buf).await?;
            let resp_len = i32::from_be_bytes(len_buf);
            if !(4..=64 * 1024 * 1024).contains(&resp_len) {
                return Err(anyhow!("invalid Kafka response frame size: {}", resp_len));
            }
            let mut resp = vec![0u8; resp_len as usize];
            self.stream.read_exact(&mut resp).await?;
            let resp_corr = i32::from_be_bytes(resp[0..4].try_into().unwrap());
            if resp_corr != corr_id {
                return Err(anyhow!(
                    "Kafka correlation_id mismatch: expected {}, got {}",
                    corr_id,
                    resp_corr
                ));
            }
            Ok(resp[4..].to_vec())
        })
        .await
        .map_err(|_| anyhow!("Kafka RPC api_key={} timed out", api_key))?
    }

    async fn authenticate_sasl(
        &mut self,
        mechanism: &str,
        username: &str,
        password: &str,
    ) -> Result<()> {
        let mech = mechanism.to_ascii_uppercase();
        // 1. SaslHandshake (api_key = 17, version = 1)
        let mut hs_body = BytesMut::new();
        write_kafka_string(&mut hs_body, &mech);
        let hs_resp = self.rpc(17, 1, &hs_body).await?;
        let mut cur = hs_resp.as_slice();
        let err_code = try_get_i16(&mut cur)?;
        if err_code != 0 {
            return Err(KafkaProtocolError::new(
                "SaslHandshake",
                err_code,
                Some(format!("rejected mechanism '{}'", mech)),
            )
            .into());
        }

        match mech.as_str() {
            "PLAIN" => {
                let mut token = Vec::with_capacity(username.len() + password.len() + 2);
                token.push(0);
                token.extend_from_slice(username.as_bytes());
                token.push(0);
                token.extend_from_slice(password.as_bytes());
                let _ = self.sasl_authenticate_step(&token).await?;
                Ok(())
            }
            "SCRAM-SHA-256" => self.scram_authenticate(username, password, false).await,
            "SCRAM-SHA-512" => self.scram_authenticate(username, password, true).await,
            other => Err(anyhow!(
                "Unsupported Kafka SASL mechanism '{}' (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)",
                other
            )),
        }
    }

    async fn sasl_authenticate_step(&mut self, auth_bytes: &[u8]) -> Result<Vec<u8>> {
        let mut req = BytesMut::new();
        write_kafka_bytes(&mut req, auth_bytes);
        let resp = self.rpc(36, 0, &req).await?;
        let mut cur = resp.as_slice();
        let err_code = try_get_i16(&mut cur)?;
        let err_msg = read_kafka_nullable_string(&mut cur)?;
        let server_bytes = read_kafka_nullable_bytes(&mut cur)?.unwrap_or_default();
        if err_code != 0 {
            return Err(KafkaProtocolError::new("SaslAuthenticate", err_code, err_msg).into());
        }
        Ok(server_bytes)
    }

    async fn scram_authenticate(
        &mut self,
        username: &str,
        password: &str,
        use_sha512: bool,
    ) -> Result<()> {
        let mut nonce_raw = [0u8; 18];
        rand::thread_rng().fill_bytes(&mut nonce_raw);
        let client_nonce = BASE64.encode(nonce_raw);
        let safe_user = username.replace('=', "=3D").replace(',', "=2C");
        let client_first_bare = format!("n={},r={}", safe_user, client_nonce);
        let client_first_msg = format!("n,,{}", client_first_bare);

        let server_first_bytes = self
            .sasl_authenticate_step(client_first_msg.as_bytes())
            .await?;
        let server_first_str = String::from_utf8(server_first_bytes)
            .context("invalid UTF-8 in SCRAM server-first-message")?;

        let mut server_nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;
        for part in server_first_str.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                server_nonce = Some(v.to_string());
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = Some(v.to_string());
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations = v.parse::<u32>().ok();
            }
        }
        let s_nonce = server_nonce.ok_or_else(|| anyhow!("SCRAM missing server nonce"))?;
        if !s_nonce.starts_with(&client_nonce) {
            return Err(anyhow!("SCRAM server nonce does not echo client nonce"));
        }
        let salt = BASE64
            .decode(salt_b64.ok_or_else(|| anyhow!("SCRAM missing salt"))?)
            .context("invalid SCRAM salt base64")?;
        let iter_count = validate_scram_iter_count(
            iterations.ok_or_else(|| anyhow!("SCRAM missing iteration count"))?,
        )?;

        let client_final_without_proof = format!("c=biws,r={}", s_nonce);
        let auth_msg = format!(
            "{},{},{}",
            client_first_bare, server_first_str, client_final_without_proof
        );

        let pwd_bytes = password.as_bytes().to_vec();
        let salt_owned = salt;
        let auth_bytes = auth_msg.into_bytes();
        let (client_proof, expected_server_sig) = tokio::task::spawn_blocking(move || {
            if use_sha512 {
                compute_scram_proof_sha512(&pwd_bytes, &salt_owned, iter_count, &auth_bytes)
            } else {
                compute_scram_proof_sha256(&pwd_bytes, &salt_owned, iter_count, &auth_bytes)
            }
        })
        .await
        .context("SCRAM PBKDF2 worker task panicked")?;

        let client_final_msg = format!(
            "{},p={}",
            client_final_without_proof,
            BASE64.encode(&client_proof)
        );
        let server_final_bytes = self
            .sasl_authenticate_step(client_final_msg.as_bytes())
            .await?;
        let server_final_str = String::from_utf8(server_final_bytes)
            .context("invalid UTF-8 in SCRAM server-final-message")?;
        verify_scram_server_final(&server_final_str, &expected_server_sig)?;
        Ok(())
    }

    pub(crate) async fn metadata(&mut self, topics: Option<&[String]>) -> Result<ClusterMetadata> {
        let ver = self.api_versions.metadata;
        let req = build_metadata_request_body_versioned(topics, ver);
        let resp = self.rpc(3, ver, &req).await?;
        parse_metadata_response_versioned(&resp, ver)
    }

    pub(crate) async fn list_offsets(&mut self, topic: &str, partition: i32, timestamp: i64) -> Result<i64> {
        let ver = self.api_versions.list_offsets;
        let req = build_list_offsets_body_versioned(topic, partition, timestamp, ver);
        let resp = self.rpc(2, ver, &req).await?;
        parse_list_offsets_response_versioned(&resp, ver)
    }

    pub(crate) async fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_wait_ms: i32,
        max_bytes: i32,
    ) -> Result<protocol::FetchPartitionResult> {
        let ver = self.api_versions.fetch;
        let req = build_fetch_body_versioned(
            topic,
            partition,
            fetch_offset,
            max_wait_ms,
            max_bytes,
            ver,
        );
        let resp = self.rpc(1, ver, &req).await?;
        parse_fetch_response_versioned(&resp, ver)
    }

    async fn rpc_no_reply(
        &mut self,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<()> {
        let corr_id = self.next_corr_id.fetch_add(1, Ordering::Relaxed);
        let frame = build_request_frame(api_key, api_version, corr_id, CLIENT_ID, body);
        tokio::time::timeout(self.timeout, async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await?;
            Ok::<(), anyhow::Error>(())
        })
        .await
        .map_err(|_| anyhow!("Kafka fire-and-forget RPC api_key={} timed out", api_key))?
    }

    pub(crate) async fn produce(
        &mut self,
        acks: i16,
        timeout_ms: i32,
        topic: &str,
        partition: i32,
        batch: &[u8],
    ) -> Result<i64> {
        let ver = self.api_versions.produce;
        let req = build_produce_v3_body(acks, timeout_ms, topic, partition, batch);
        if acks == 0 {
            self.rpc_no_reply(0, ver, &req).await?;
            return Ok(0);
        }
        let resp = self.rpc(0, ver, &req).await?;
        parse_produce_v3_response(&resp)
    }
}

pub(crate) fn validate_scram_iter_count(iter_count: u32) -> Result<u32> {
    if !(4096..=1_000_000).contains(&iter_count) {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: SCRAM iteration count {} out of allowed bounds (4096..=1000000)",
            iter_count
        ));
    }
    Ok(iter_count)
}

pub(crate) fn verify_scram_server_final(server_final_str: &str, expected_server_sig: &[u8]) -> Result<()> {
    let mut verifier: Option<&str> = None;
    for part in server_final_str.split(',') {
        let p = part.trim();
        if let Some(err) = p.strip_prefix("e=") {
            return Err(anyhow!(
                "FATAL_POLICY_ERROR: SCRAM server-final-message reported error: {}",
                err
            ));
        }
        if let Some(v) = p.strip_prefix("v=") {
            verifier = Some(v);
        }
    }
    let Some(v) = verifier else {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: SCRAM server-final-message missing required 'v=' server signature"
        ));
    };
    let expected_b64 = BASE64.encode(expected_server_sig);
    if v != expected_b64 {
        return Err(anyhow!(
            "FATAL_POLICY_ERROR: SCRAM server signature verification failed"
        ));
    }
    Ok(())
}

pub(crate) fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let base_mac = <Hmac<Sha256> as Mac>::new_from_slice(password).expect("hmac key");
    let mut mac = base_mac.clone();
    mac.update(salt);
    mac.update(&1u32.to_be_bytes());
    let mut u: [u8; 32] = mac.finalize().into_bytes().into();
    let mut out = u;
    for _ in 1..iterations {
        let mut m = base_mac.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for i in 0..32 {
            out[i] ^= u[i];
        }
    }
    out
}

pub(crate) fn compute_scram_proof_sha256(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    auth_msg: &[u8],
) -> (Vec<u8>, Vec<u8>) {
    let salted = pbkdf2_hmac_sha256(password, salt, iterations);
    let mut ck_mac = <Hmac<Sha256> as Mac>::new_from_slice(&salted).expect("hmac");
    ck_mac.update(b"Client Key");
    let client_key: [u8; 32] = ck_mac.finalize().into_bytes().into();

    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let mut cs_mac = <Hmac<Sha256> as Mac>::new_from_slice(&stored_key).expect("hmac");
    cs_mac.update(auth_msg);
    let client_sig: [u8; 32] = cs_mac.finalize().into_bytes().into();

    let mut proof = vec![0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_sig[i];
    }

    let mut sk_mac = <Hmac<Sha256> as Mac>::new_from_slice(&salted).expect("hmac");
    sk_mac.update(b"Server Key");
    let server_key: [u8; 32] = sk_mac.finalize().into_bytes().into();
    let mut ss_mac = <Hmac<Sha256> as Mac>::new_from_slice(&server_key).expect("hmac");
    ss_mac.update(auth_msg);
    let server_sig = ss_mac.finalize().into_bytes().to_vec();
    (proof, server_sig)
}

fn pbkdf2_hmac_sha512(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 64] {
    let base_mac = <Hmac<Sha512> as Mac>::new_from_slice(password).expect("hmac key");
    let mut mac = base_mac.clone();
    mac.update(salt);
    mac.update(&1u32.to_be_bytes());
    let mut u: [u8; 64] = mac.finalize().into_bytes().into();
    let mut out = u;
    for _ in 1..iterations {
        let mut m = base_mac.clone();
        m.update(&u);
        u = m.finalize().into_bytes().into();
        for i in 0..64 {
            out[i] ^= u[i];
        }
    }
    out
}

pub(crate) fn compute_scram_proof_sha512(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    auth_msg: &[u8],
) -> (Vec<u8>, Vec<u8>) {
    let salted = pbkdf2_hmac_sha512(password, salt, iterations);
    let mut ck_mac = <Hmac<Sha512> as Mac>::new_from_slice(&salted).expect("hmac");
    ck_mac.update(b"Client Key");
    let client_key: [u8; 64] = ck_mac.finalize().into_bytes().into();

    let stored_key: [u8; 64] = Sha512::digest(client_key).into();
    let mut cs_mac = <Hmac<Sha512> as Mac>::new_from_slice(&stored_key).expect("hmac");
    cs_mac.update(auth_msg);
    let client_sig: [u8; 64] = cs_mac.finalize().into_bytes().into();

    let mut proof = vec![0u8; 64];
    for i in 0..64 {
        proof[i] = client_key[i] ^ client_sig[i];
    }

    let mut sk_mac = <Hmac<Sha512> as Mac>::new_from_slice(&salted).expect("hmac");
    sk_mac.update(b"Server Key");
    let server_key: [u8; 64] = sk_mac.finalize().into_bytes().into();
    let mut ss_mac = <Hmac<Sha512> as Mac>::new_from_slice(&server_key).expect("hmac");
    ss_mac.update(auth_msg);
    let server_sig = ss_mac.finalize().into_bytes().to_vec();
    (proof, server_sig)
}
