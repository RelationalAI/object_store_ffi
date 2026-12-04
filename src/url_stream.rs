//! Streaming GET of an `http(s)://` URL, for data outside an object store (for example a
//! public dataset). The body is a `ReadStream`, as `get_stream` returns.
//!
//! https connections use the process-wide rustls provider (see
//! `install_default_crypto_provider`), so they offer the hybrid post-quantum key exchange
//! X25519MLKEM768 first.

use crate::error::{Error, RetryState};
use crate::stream::GetStreamResponse;
use crate::util::{with_decoder, Compression};
use crate::{
    export_runtime_op, install_default_crypto_provider, parse_retry_config, with_cancellation,
    CResult, NotifyGuard, RawConfig, ResponseGuard, RT,
};

use futures_util::TryStreamExt;
use object_store::RetryConfig;
use reqwest::header::CONTENT_ENCODING;
use reqwest::redirect::Policy;
use reqwest::Url;
use std::ffi::{c_char, c_void};
use std::time::Duration;
use tokio::io::{AsyncRead, BufReader};
use tokio_util::io::StreamReader;

/// A client that trusts the platform's roots, or the certificates in the file that
/// `SSL_CERT_FILE` names when the client is built.
fn http_client() -> crate::Result<reqwest::Client> {
    // `start()` does this too. Repeated so that a client built before it (as in tests) does
    // not fall back to reqwest's default provider, `ring`, which has no post-quantum groups.
    install_default_crypto_provider();
    let _guard = RT.get().map(|runtime| runtime.enter());
    // Never from https to http: that would send the rest of the exchange in the clear.
    let redirect = Policy::custom(|attempt| {
        let from_https = attempt.previous().iter().any(|u| u.scheme() == "https");
        if from_https && attempt.url().scheme() != "https" {
            attempt.error("refusing to follow a redirect from https to http")
        } else if attempt.previous().len() > 10 {
            attempt.error("too many redirects")
        } else {
            attempt.follow()
        }
    });
    Ok(reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(120))
        .redirect(redirect)
        .build()?)
}

/// Sends a GET for `url` and returns its body as a reader, decoded according to a gzip
/// `Content-Encoding` and then decompressed with `compression`.
///
/// Retries connection failures, timeouts and server errors (5xx) per `retry_config`, until
/// the response starts; a failure while reading the body is returned. Errors leave out the
/// URL, whose query string may hold secrets (for example a presigned URL).
pub async fn get_url_stream_reader(
    url: &str,
    compression: Compression,
    retry_config: RetryConfig,
) -> crate::Result<Box<dyn AsyncRead + Send + Unpin>> {
    open(http_client()?, url, compression, retry_config).await
}

async fn open(
    client: reqwest::Client,
    url: &str,
    compression: Compression,
    retry_config: RetryConfig,
) -> crate::Result<Box<dyn AsyncRead + Send + Unpin>> {
    let url = Url::parse(url).map_err(Error::invalid_config_err("failed to parse url"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::invalid_config(format!(
            "unsupported url scheme `{}`, expected http or https",
            url.scheme()
        )));
    }
    let mut retry_state = RetryState::new(retry_config);
    let response = loop {
        let response = client.get(url.clone()).send().await;
        match response.and_then(|r| r.error_for_status()) {
            Ok(response) => break response,
            Err(e) => {
                let (e, info, duration) = retry_state.should_retry(e.without_url().into())?;
                tracing::info!("retrying GET after {duration:?} ({:?}): {e}", info.reason);
                tokio::time::sleep(duration).await;
            }
        }
    };
    // Servers may apply a coding unasked, for example to an object stored with one.
    let coding = match response.headers().get(CONTENT_ENCODING) {
        None => Compression::None,
        Some(v) if v.as_bytes().eq_ignore_ascii_case(b"identity") => Compression::None,
        Some(v) if v.as_bytes().eq_ignore_ascii_case(b"gzip") => Compression::Gzip,
        Some(v) => {
            return Err(Error::invalid_response(format!(
                "unsupported Content-Encoding `{}`",
                String::from_utf8_lossy(v.as_bytes())
            )))
        }
    };
    let body = response
        .bytes_stream()
        .map_err(|e| std::io::Error::other(e.without_url()));
    let decoded = with_decoder(coding, StreamReader::new(body));
    Ok(with_decoder(
        compression,
        BufReader::with_capacity(64 * 1024, decoded),
    ))
}

/// The config of `get_url_stream`: a JSON object with the retry settings only
/// (`max_retries`, `retry_timeout_secs`, `initial_backoff_ms`, `max_backoff_ms`,
/// `backoff_exp_base`). Null means the defaults.
fn parse_config(config: *const RawConfig) -> crate::Result<RetryConfig> {
    if config.is_null() {
        return Ok(RetryConfig::default());
    }
    let mut map = unsafe { &*config }.as_map()?;
    let retry_config = parse_retry_config(&mut map)?;
    match map.keys().next() {
        Some(key) => Err(Error::invalid_config(format!(
            "unknown get_url_stream config key `{key}`"
        ))),
        None => Ok(retry_config),
    }
}

export_runtime_op!(
    get_url_stream,
    GetStreamResponse,
    || {
        let url = unsafe { std::ffi::CStr::from_ptr(url) }
            .to_str()
            .map_err(|_| anyhow::anyhow!("url is not valid utf8"))?
            .to_string();
        let compression = Compression::try_from(decompress)?;
        let retry_config = parse_config(config)?;
        Ok((http_client()?, url, compression, retry_config))
    },
    state,
    async move {
        let (client, url, compression, retry_config) = state;
        open(client, &url, compression, retry_config).await
    },
    url: *const c_char,
    decompress: *const c_char,
    config: *const RawConfig
);
