use anyhow::{Context, Result};
use mongodb::options::ClientOptions;
use mongodb::Client;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, ResourceId};

/// Strict RFC 3986 percent-encoding (spaces encoded as `%20`, never `+`) for MongoDB URI components.
pub fn rfc3986_percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub(crate) fn format_mongo_host_list(raw_host: &str, default_port: u16) -> String {
    let parts: Vec<String> = raw_host
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|h| {
            if h.starts_with('[') {
                if h.contains("]:") {
                    h.to_string()
                } else {
                    format!("{}:{}", h, default_port)
                }
            } else if let Some((left, right)) = h.rsplit_once(':') {
                if !right.is_empty()
                    && right.chars().all(|c| c.is_ascii_digit())
                    && !left.contains(':')
                {
                    // Explicit host:port already provided — do NOT append `:port` again
                    h.to_string()
                } else if h.contains(':') {
                    // Bare IPv6 literal without brackets
                    format!("[{}]:{}", h, default_port)
                } else {
                    format!("{}:{}", h, default_port)
                }
            } else {
                format!("{}:{}", h, default_port)
            }
        })
        .collect();
    if parts.is_empty() {
        format!("127.0.0.1:{}", default_port)
    } else {
        parts.join(",")
    }
}

/// Pure-Rust MongoDB connector supporting ReplicaSet / SRV, document schema inference,
/// Change Streams (`ResumeToken` checkpointing), and bulk Upsert / Delete.
#[derive(Clone)]
pub struct MongoDbConnector {
    pub(crate) ds: DataSourceSpec,
    pub(crate) timeout: Duration,
    client_cell: Arc<OnceCell<Client>>,
    pub(crate) bulk_write_supported: Arc<AtomicBool>,
}

impl MongoDbConnector {
    pub fn new(ds: &DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        Ok(Self {
            ds: ds.clone(),
            timeout: Duration::from_secs(adv.query_timeout_secs.clamp(10, 300)),
            client_cell: Arc::new(OnceCell::new()),
            bulk_write_supported: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn build_connection_uri(&self) -> String {
        if let Some(raw_uri) = self
            .ds
            .extra_config
            .get("mongo_uri")
            .or_else(|| self.ds.extra_config.get("uri"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| s.starts_with("mongodb://") || s.starts_with("mongodb+srv://"))
        {
            return raw_uri.to_string();
        }
        let scheme = match self.ds.protocol.as_deref().map(str::trim) {
            Some(p) if p.eq_ignore_ascii_case("mongodb+srv") => "mongodb+srv",
            _ => "mongodb",
        };
        let auth = if !self.ds.username.is_empty() {
            let u = rfc3986_percent_encode(&self.ds.username);
            let p = rfc3986_percent_encode(&self.ds.password);
            format!("{}:{}@", u, p)
        } else {
            String::new()
        };
        let host_part = if scheme == "mongodb+srv" {
            self.ds.host.trim().to_string()
        } else {
            format_mongo_host_list(self.ds.host.trim(), self.ds.port)
        };
        let mut params = Vec::new();
        if let Some(auth_src) = self
            .ds
            .extra_config
            .get("auth_source")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            params.push(format!("authSource={}", rfc3986_percent_encode(auth_src)));
        }
        if let Some(rs) = self
            .ds
            .extra_config
            .get("replica_set")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            params.push(format!("replicaSet={}", rfc3986_percent_encode(rs)));
        }
        let extra_tls = self
            .ds
            .extra_config
            .get("tls")
            .and_then(|v| {
                v.as_bool().or_else(|| {
                    v.as_str().map(|s| {
                        matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes")
                    })
                })
            })
            .unwrap_or(false);
        let use_tls = self.ds.verify_ssl || extra_tls || scheme == "mongodb+srv";
        if self.ds.verify_ssl || extra_tls {
            params.push("tls=true".to_string());
        }
        if use_tls && !self.ds.verify_ssl {
            params.push("tlsAllowInvalidCertificates=true".to_string());
        }
        let direct_conn = self
            .ds
            .extra_config
            .get("direct_connection")
            .or_else(|| self.ds.extra_config.get("directConnection"))
            .and_then(|v| {
                v.as_bool().or_else(|| {
                    v.as_str().map(|s| {
                        matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes")
                    })
                })
            })
            .unwrap_or(false);
        if direct_conn {
            params.push("directConnection=true".to_string());
        }
        let db_part = rfc3986_percent_encode(self.ds.database.trim());
        let query = if params.is_empty() {
            String::new()
        } else {
            format!("?{}", params.join("&"))
        };
        format!("{}://{}{}/{}{}", scheme, auth, host_part, db_part, query)
    }

    pub(crate) async fn get_client(&self) -> Result<&Client> {
        self.client_cell
            .get_or_try_init(|| async {
                let uri = self.build_connection_uri();
                let mut opts = ClientOptions::parse(&uri)
                    .await
                    .context("failed to parse MongoDB connection URI")?;
                opts.connect_timeout = Some(Duration::from_secs(15));
                opts.server_selection_timeout = Some(self.timeout.min(Duration::from_secs(30)));
                Client::with_options(opts).context("failed to build MongoDB client")
            })
            .await
    }

    pub(crate) fn resolve_db<'a>(&'a self, res: &'a ResourceId) -> String {
        self.resolve_db_name(&res.namespace)
    }

    pub(crate) fn resolve_db_name(&self, namespace: &str) -> String {
        if !namespace.trim().is_empty() && namespace != "_default" {
            namespace.trim().to_string()
        } else if !self.ds.database.trim().is_empty() {
            self.ds.database.trim().to_string()
        } else {
            "admin".to_string()
        }
    }
}
