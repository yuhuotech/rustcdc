use anyhow::{anyhow, Context, Result};
use rustls::pki_types::ServerName;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_postgres::config::SslMode;
use tokio_postgres::{Client, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::warn;
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, ResourceId};

#[derive(Debug)]
struct PgNoCertVerifier;

impl rustls::client::danger::ServerCertVerifier for PgNoCertVerifier {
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

/// Resolves `(use_tls, verify_cert)` from `ds.protocol`, `extra_config["sslmode"]`, and `ds.verify_ssl`.
pub fn resolve_pg_tls_mode(ds: &DataSourceSpec) -> (bool, bool) {
    let sslmode = ds
        .extra_config
        .get("sslmode")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase());
    let proto_tls = ds
        .protocol
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .is_some_and(|p| matches!(p.as_str(), "ssl" | "tls" | "https" | "postgres+tls" | "postgresql+tls"));
    let sslmode_tls = sslmode
        .as_deref()
        .is_some_and(|m| matches!(m, "require" | "verify-ca" | "verify-full"));
    let use_tls = if sslmode.as_deref() == Some("disable") {
        false
    } else {
        ds.verify_ssl || proto_tls || sslmode_tls
    };
    let verify_cert = ds.verify_ssl || matches!(sslmode.as_deref(), Some("verify-ca" | "verify-full"));
    (use_tls, verify_cert)
}

const PG_WRITE_POOL_MAX: usize = 8;

/// Pure-Rust PostgreSQL connector using `tokio-postgres` + `tokio-postgres-rustls`.
#[derive(Clone)]
pub struct PostgresConnector {
    pub(crate) ds: DataSourceSpec,
    pub(crate) timeout: Duration,
    write_client_pool: Arc<Mutex<Vec<Client>>>,
}

impl PostgresConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        Ok(Self {
            ds: ds.clone(),
            timeout: Duration::from_secs(adv.query_timeout_secs.clamp(10, 3600)),
            write_client_pool: Arc::new(Mutex::new(Vec::new())),
        })
    }

    pub(crate) async fn apply_statement_timeout(&self, client: &Client) -> Result<()> {
        let stmt_timeout_ms = self.timeout.as_millis().clamp(1_000, 3_600_000);
        tokio::time::timeout(
            self.timeout,
            client.batch_execute(&format!("SET statement_timeout = '{}ms'", stmt_timeout_ms)),
        )
        .await
        .map_err(|_| anyhow!("PostgreSQL SET statement_timeout timed out"))?
        .context("PostgreSQL SET statement_timeout failed")?;
        Ok(())
    }

    async fn connect_write_client_fresh(&self) -> Result<Client> {
        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        Ok(client)
    }

    pub(crate) async fn take_or_connect_write_client(&self) -> Result<Client> {
        loop {
            let cached = {
                let mut guard = self.write_client_pool.lock().await;
                guard.pop()
            };
            let Some(client) = cached else {
                break;
            };
            if !client.is_closed()
                && tokio::time::timeout(Duration::from_secs(5), client.simple_query(""))
                    .await
                    .is_ok_and(|r| r.is_ok())
            {
                return Ok(client);
            }
        }
        self.connect_write_client_fresh().await
    }

    pub(crate) async fn return_write_client(&self, client: Client) {
        if !client.is_closed() {
            let mut guard = self.write_client_pool.lock().await;
            if guard.len() < PG_WRITE_POOL_MAX {
                guard.push(client);
            }
        }
    }

    pub(crate) fn resolve_schema<'a>(&'a self, res: &'a ResourceId) -> String {
        if let Some(ref s) = res.schema {
            if !s.trim().is_empty() {
                return s.trim().to_string();
            }
        }
        let ns = res.namespace.trim();
        if !ns.is_empty() && ns != "_default" {
            return ns.to_string();
        }
        self.ds
            .extra_config
            .get("schema")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("public")
            .to_string()
    }

    pub async fn probe_scalar_text(&self, sql: &str) -> Result<Option<String>> {
        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        let row = tokio::time::timeout(self.timeout, client.query_opt(sql, &[]))
            .await
            .map_err(|_| anyhow!("PostgreSQL probe query timed out"))??;
        Ok(row.and_then(|r| r.try_get::<_, Option<String>>(0).ok().flatten()))
    }

    pub async fn query_string_column(&self, sql: &str) -> Result<Vec<String>> {
        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        let rows = tokio::time::timeout(self.timeout, client.query(sql, &[]))
            .await
            .map_err(|_| anyhow!("PostgreSQL column query timed out"))??;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            if let Ok(Some(s)) = r.try_get::<_, Option<String>>(0) {
                out.push(s);
            }
        }
        Ok(out)
    }

    pub async fn query_records(&self, sql: &str) -> Result<Vec<rustcdc_protocol::RowRecord>> {
        let client = self.connect().await?;
        self.apply_statement_timeout(&client).await?;
        let rows = tokio::time::timeout(self.timeout, client.query(sql, &[]))
            .await
            .map_err(|_| anyhow!("PostgreSQL query_records timed out"))??;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(crate::decode::pg_row_to_record(&r)?);
        }
        Ok(out)
    }

    pub(crate) async fn connect(&self) -> Result<Client> {
        let mut cfg = tokio_postgres::Config::new();
        cfg.host(&self.ds.host);
        cfg.port(self.ds.port);
        if !self.ds.username.is_empty() {
            cfg.user(&self.ds.username);
        }
        if !self.ds.password.is_empty() {
            cfg.password(&self.ds.password);
        }
        let db = if self.ds.database.trim().is_empty() {
            "postgres"
        } else {
            self.ds.database.trim()
        };
        cfg.dbname(db);
        cfg.connect_timeout(Duration::from_secs(15));
        cfg.keepalives(true);
        cfg.keepalives_idle(Duration::from_secs(30));
        cfg.keepalives_interval(Duration::from_secs(10));
        cfg.keepalives_retries(3);

        let (use_tls, verify_cert) = resolve_pg_tls_mode(&self.ds);
        if use_tls {
            cfg.ssl_mode(SslMode::Require);
            #[allow(deprecated)] // Workspace Cargo.toml explicitly enables rustls `ring`.
            let provider = rustls::crypto::CryptoProvider::get_default()
                .cloned()
                .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()));
            let builder = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| anyhow!("PostgreSQL TLS config error: {}", e))?;
            let tls_cfg = if verify_cert {
                let mut roots = rustls::RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                builder
                    .with_root_certificates(roots)
                    .with_no_client_auth()
            } else {
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(PgNoCertVerifier))
                    .with_no_client_auth()
            };
            let tls = MakeRustlsConnect::new(tls_cfg);
            let (client, conn) = tokio::time::timeout(self.timeout, cfg.connect(tls))
                .await
                .map_err(|_| anyhow!("PostgreSQL TLS connect timed out"))?
                .context("PostgreSQL TLS connect failed")?;
            tokio::spawn(async move {
                if let Err(e) = conn.await {
                    warn!("PostgreSQL TLS connection closed: {}", e);
                }
            });
            Ok(client)
        } else {
            let (client, conn) = tokio::time::timeout(self.timeout, cfg.connect(NoTls))
                .await
                .map_err(|_| anyhow!("PostgreSQL connect timed out"))?
                .context("PostgreSQL connect failed")?;
            tokio::spawn(async move {
                if let Err(e) = conn.await {
                    warn!("PostgreSQL connection closed: {}", e);
                }
            });
            Ok(client)
        }
    }
}
