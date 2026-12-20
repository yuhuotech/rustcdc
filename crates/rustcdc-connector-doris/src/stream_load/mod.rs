mod encoding;
mod loader;
mod two_pc;
mod types;
mod url_label;

#[cfg(test)]
mod tests;

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use reqwest::header::HeaderValue;
use reqwest::redirect::Policy;
use reqwest::Client;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use url::Url;
use rustcdc_protocol::{
    BinaryHandlingMode, DataSourceSpec, DecimalHandlingMode, EffectiveAdvancedParams,
};

#[cfg(test)]
pub(crate) use encoding::validate_partial_columns_homogeneous;
pub(crate) use encoding::validate_partial_columns_homogeneous_refs;
pub use types::{DorisBatchRow, DorisBatchRowRef, StreamLoadOutcome, StreamLoadResponse};
pub use url_label::{
    build_retry_label, redact_url_credentials, rewrite_be_url, rewrite_be_url_with_base,
    sanitize_doris_label, sanitize_doris_label_with_max, validate_doris_redirect_url,
};

use url_label::format_host_for_url;

#[derive(Clone)]
pub struct DorisStreamLoader {
    http: Client,
    ds: DataSourceSpec,
    redirect_host_override: Option<String>,
    extra_props: BTreeMap<String, String>,
    omit_null_fields: bool,
    use_copy_into: bool,
    timeout_secs: u64,
    max_retries: u32,
    binary_handling_mode: BinaryHandlingMode,
    decimal_handling_mode: DecimalHandlingMode,
    /// Automatically flips true if the configured endpoint does not issue 307 redirects (e.g.
    /// direct BE or proxy forwarding 307s), so future batches upload directly without an empty probe.
    direct_mode: Arc<AtomicBool>,
}

impl DorisStreamLoader {
    pub fn new(ds: DataSourceSpec, adv: &EffectiveAdvancedParams) -> Result<Self> {
        let timeout_secs = adv
            .doris_stream_load_props
            .iter()
            .find(|(k, _)| k.trim().eq_ignore_ascii_case("timeout"))
            .and_then(|(_, v)| v.trim().parse::<u64>().ok())
            .unwrap_or(600);
        let use_copy_into = adv.doris_load_method.eq_ignore_ascii_case("copy_into")
            || ds
                .extra_config
                .get("load_method")
                .and_then(|v| v.as_str())
                .is_some_and(|s| {
                    matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "copy_into" | "copy-into" | "copy"
                    )
                });
        let connect_timeout_secs = adv.connect_timeout_secs.clamp(1, 600);
        let http = Client::builder()
            .redirect(Policy::none())
            .pool_max_idle_per_host(6)
            .pool_idle_timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(connect_timeout_secs))
            .timeout(Duration::from_secs(timeout_secs.max(30)))
            .danger_accept_invalid_certs(!ds.verify_ssl)
            .build()
            .context("failed to build Doris Stream Load HTTP client")?;
        let ds_redirect_override = ds
            .extra_config
            .get("doris_redirect_host")
            .or_else(|| ds.extra_config.get("redirect_host"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        Ok(Self {
            http,
            ds,
            redirect_host_override: ds_redirect_override,
            extra_props: adv.doris_stream_load_props.clone(),
            omit_null_fields: adv.doris_omit_null_fields,
            use_copy_into,
            timeout_secs,
            max_retries: adv.sink_max_retries.clamp(1, 20),
            binary_handling_mode: adv.binary_handling_mode,
            decimal_handling_mode: adv.decimal_handling_mode,
            direct_mode: Arc::new(AtomicBool::new(false)),
        })
    }

    fn scheme(&self) -> &'static str {
        if let Some(proto) = self.ds.protocol.as_deref().map(str::trim) {
            if proto.eq_ignore_ascii_case("https") {
                return "https";
            }
            if proto.eq_ignore_ascii_case("http") {
                return "http";
            }
        }
        if self.ds.verify_ssl {
            "https"
        } else {
            "http"
        }
    }

    fn build_root_url(&self, segments: &[&str]) -> Result<String> {
        let mut url = Url::parse(&format!(
            "{}://{}:{}/",
            self.scheme(),
            format_host_for_url(&self.ds.host),
            self.http_port()
        ))?;
        {
            let mut segs = url
                .path_segments_mut()
                .map_err(|_| anyhow!("invalid Doris FE base URL"))?;
            for s in segments {
                segs.push(s);
            }
        }
        Ok(url.to_string())
    }

    fn build_api_url(&self, segments: &[&str]) -> Result<String> {
        let mut url = Url::parse(&format!(
            "{}://{}:{}/",
            self.scheme(),
            format_host_for_url(&self.ds.host),
            self.http_port()
        ))?;
        {
            let mut segs = url
                .path_segments_mut()
                .map_err(|_| anyhow!("invalid Doris FE base URL"))?;
            segs.push("api");
            for s in segments {
                segs.push(s);
            }
        }
        Ok(url.to_string())
    }

    fn auth_header_value(&self) -> HeaderValue {
        let encoded = BASE64.encode(format!("{}:{}", self.ds.username, self.ds.password));
        HeaderValue::from_str(&format!("Basic {}", encoded)).expect("valid base64 auth header")
    }

    fn http_port(&self) -> u16 {
        self.ds.http_port.unwrap_or(8030)
    }
}
