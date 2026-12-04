//! Streaming GET of a plain `http(s)://` URL, for data that does not live in an object store
//! (for example a public dataset).
//!
//! The body is exposed as a `ReadStream`, the type `get_stream` returns, so callers read it
//! with `read_from_stream`, `bytes_available` and `is_end_of_stream`, and free it with
//! `destroy_read_stream`.
//!
//! Requests share `reqwest` clients, which use the process-wide rustls provider that `start()`
//! installs (see `install_default_crypto_provider`): https connections offer the hybrid
//! post-quantum key exchange X25519MLKEM768 first.

use crate::error::{Error, RetryState};
use crate::stream::GetStreamResponse;
use crate::util::{with_decoder, Compression};
use crate::{
    export_runtime_op, install_default_crypto_provider, parse_retry_config, with_cancellation,
    CResult, NotifyGuard, RawConfig, ResponseGuard, RT,
};

use bytes::Bytes;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt};
use object_store::RetryConfig;
use once_cell::sync::Lazy;
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT_ENCODING, ACCEPT_RANGES, CONTENT_ENCODING, CONTENT_LENGTH,
    CONTENT_RANGE, ETAG, IF_RANGE, LAST_MODIFIED, RANGE,
};
use reqwest::{StatusCode, Url};
use std::collections::HashMap;
use std::ffi::{c_char, c_void, OsString};
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncRead, BufReader};
use tokio_util::io::StreamReader;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest time to wait for the next bytes of a response before the read fails (and is
/// retried, see `ResumableBody`).
const READ_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_REDIRECTS: usize = 10;

/// Clients by the value of `SSL_CERT_FILE` they were built with (see `http_client`).
static HTTP_CLIENTS: Lazy<Mutex<HashMap<Option<OsString>, reqwest::Client>>> =
    Lazy::new(Default::default);

/// The client for the current trust settings.
///
/// A client reads its trusted roots when it is built: the platform's, or the certificates in
/// the file that `SSL_CERT_FILE` names. Clients are kept per value of that variable, so that a
/// change takes effect for later requests, as it does for the object store clients, which are
/// built per config. Callers on the FFI path call this on the calling thread.
fn http_client() -> crate::Result<reqwest::Client> {
    let key = std::env::var_os("SSL_CERT_FILE");
    let mut clients = HTTP_CLIENTS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(client) = clients.get(&key) {
        return Ok(client.clone());
    }
    // `start()` already did this. Repeated here so that the client never falls back to
    // reqwest's default provider (`ring`, classical key exchange only) if it is built
    // before `start()`, as in tests.
    install_default_crypto_provider();
    // Building outside a runtime is fine, but some resolvers expect one.
    let _guard = RT.get().map(|runtime| runtime.enter());
    let client = reqwest::Client::builder()
        .user_agent(concat!("object_store_ffi/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_TIMEOUT)
        .redirect(redirect_policy())
        // `open_url_stream` decodes content codings itself, after `ResumableBody`, whose
        // resume offsets count the bytes as sent. If reqwest decoded them (it does when a
        // crate in the build enables its `gzip`, `deflate`, `zstd` or `brotli` feature), the
        // offsets would count decoded bytes and a resumed download would be corrupt.
        .no_gzip()
        .no_deflate()
        .no_zstd()
        .no_brotli()
        .build()?;
    clients.insert(key, client.clone());
    Ok(client)
}

/// Follows up to `MAX_REDIRECTS` redirects, but never from https to http: that would send
/// the rest of the exchange in the clear.
fn redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let from_https = attempt.previous().iter().any(|url| url.scheme() == "https");
        if attempt.previous().len() > MAX_REDIRECTS {
            attempt.error(format!("too many redirects (more than {MAX_REDIRECTS})"))
        } else if from_https && attempt.url().scheme() != "https" {
            attempt.error("refusing to follow a redirect from https to http")
        } else {
            attempt.follow()
        }
    })
}

/// The URL as it may appear in errors and logs: without credentials, query or fragment,
/// which can hold secrets (for example presigned URLs).
fn redact(url: &Url) -> String {
    let mut url = url.clone();
    redact_in_place(&mut url);
    url.to_string()
}

fn redact_in_place(url: &mut Url) {
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
}

fn redact_error(mut error: reqwest::Error) -> Error {
    if let Some(url) = error.url_mut() {
        redact_in_place(url);
    }
    error.into()
}

fn parse_url(url: &str) -> crate::Result<Url> {
    let url = Url::parse(url).map_err(Error::invalid_config_err("failed to parse url"))?;
    match url.scheme() {
        "http" | "https" => Ok(url),
        scheme => Err(Error::invalid_config(format!(
            "unsupported url scheme `{scheme}`, expected http or https"
        ))),
    }
}

/// Sends a GET for `url`. With `resume_from`, asks for the rest of the representation from
/// that offset on, provided that it still matches the validator.
async fn send(
    client: &reqwest::Client,
    url: &Url,
    resume_from: Option<(u64, &HeaderValue)>,
) -> crate::Result<reqwest::Response> {
    // Ask for the representation itself, so that byte offsets for resuming refer to what we
    // receive. Servers may still apply a content coding; `open` decodes it.
    let mut request = client.get(url.clone()).header(ACCEPT_ENCODING, "identity");
    if let Some((offset, validator)) = resume_from {
        request = request
            .header(RANGE, format!("bytes={offset}-"))
            .header(IF_RANGE, validator.clone());
    }
    let response = request.send().await.map_err(redact_error)?;
    response.error_for_status().map_err(redact_error)
}

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers.get(CONTENT_LENGTH)?.to_str().ok()?.parse().ok()
}

/// The validator for `If-Range` when resuming, if the server supports byte ranges for this
/// resource: a strong entity tag, else the modification date.
fn resume_validator(headers: &HeaderMap) -> Option<HeaderValue> {
    let accepts_ranges = headers
        .get_all(ACCEPT_RANGES)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|unit| unit.trim().eq_ignore_ascii_case("bytes"));
    if !accepts_ranges {
        return None;
    }
    match headers.get(ETAG) {
        Some(etag) if !etag.as_bytes().starts_with(b"W/") => Some(etag.clone()),
        _ => headers.get(LAST_MODIFIED).cloned(),
    }
}

fn content_coding(headers: &HeaderMap) -> crate::Result<Compression> {
    let Some(value) = headers.get(CONTENT_ENCODING) else {
        return Ok(Compression::None);
    };
    let value = value
        .to_str()
        .map_err(|_| Error::invalid_response("invalid Content-Encoding header"))?;
    let codings: Vec<_> = value
        .split(',')
        .map(|c| c.trim().to_ascii_lowercase())
        .filter(|c| !c.is_empty() && c != "identity")
        .collect();
    match codings.as_slice() {
        [] => Ok(Compression::None),
        [c] if c == "gzip" || c == "x-gzip" => Ok(Compression::Gzip),
        // HTTP's "deflate" is the zlib format (RFC 9110, section 8.4.1.2).
        [c] if c == "deflate" => Ok(Compression::Zlib),
        [c] if c == "zstd" => Ok(Compression::Zstd),
        _ => Err(Error::invalid_response(format!(
            "unsupported Content-Encoding `{value}`"
        ))),
    }
}

/// The body of a GET response as a stream of byte chunks. If the connection fails partway
/// through and the server supports byte ranges, it requests the rest with
/// `Range`/`If-Range` (retrying with backoff per `retry_config`) and continues; otherwise the
/// error is returned.
struct ResumableBody {
    client: reqwest::Client,
    url: Url,
    validator: Option<HeaderValue>,
    total: Option<u64>,
    received: u64,
    body: BoxStream<'static, reqwest::Result<Bytes>>,
    retry_config: RetryConfig,
    retry_state: RetryState,
    received_at_last_error: u64,
}

impl ResumableBody {
    fn new(
        client: reqwest::Client,
        url: Url,
        response: reqwest::Response,
        retry_config: RetryConfig,
    ) -> Self {
        let headers = response.headers();
        ResumableBody {
            validator: resume_validator(headers),
            total: content_length(headers),
            received: 0,
            retry_state: RetryState::new(retry_config.clone()),
            received_at_last_error: 0,
            body: response.bytes_stream().boxed(),
            client,
            url,
            retry_config,
        }
    }

    fn into_stream(self) -> BoxStream<'static, std::io::Result<Bytes>> {
        futures_util::stream::try_unfold(self, |body| body.next_chunk())
            .map_err(std::io::Error::other)
            .boxed()
    }

    async fn next_chunk(mut self) -> crate::Result<Option<(Bytes, Self)>> {
        loop {
            match self.body.next().await {
                Some(Ok(chunk)) => {
                    self.received += chunk.len() as u64;
                    return Ok(Some((chunk, self)));
                }
                Some(Err(e)) => self.resume(redact_error(e)).await?,
                None => {
                    return match self.total {
                        Some(total) if total != self.received => {
                            Err(Error::invalid_response(format!(
                                "response body of {} ended after {} of {} bytes",
                                redact(&self.url),
                                self.received,
                                total
                            )))
                        }
                        _ => Ok(None),
                    };
                }
            }
        }
    }

    /// Replaces the failed body with the rest of the representation, or returns the error.
    async fn resume(&mut self, error: Error) -> crate::Result<()> {
        let Some(validator) = self.validator.clone() else {
            return Err(error);
        };
        // The retry budget applies to failures without progress in between.
        if self.received > self.received_at_last_error {
            self.retry_state = RetryState::new(self.retry_config.clone());
            self.received_at_last_error = self.received;
        }
        let mut error = error;
        loop {
            let (e, info, duration) = self.retry_state.should_retry(error)?;
            tracing::info!(
                "resuming GET of {} at byte {} after {:?} (reason: {:?}): {}",
                redact(&self.url),
                self.received,
                duration,
                info.reason,
                e
            );
            tokio::time::sleep(duration).await;
            let response = send(&self.client, &self.url, Some((self.received, &validator))).await;
            match response.and_then(|r| self.check_resumed(r)) {
                Ok(response) => {
                    self.body = response.bytes_stream().boxed();
                    return Ok(());
                }
                Err(e) => error = e,
            }
        }
    }

    /// Checks that `response` carries the rest of the same representation.
    fn check_resumed(&self, response: reqwest::Response) -> crate::Result<reqwest::Response> {
        if response.status() != StatusCode::PARTIAL_CONTENT {
            // With `If-Range`, a full (200) response means the resource changed.
            return Err(Error::invalid_response(format!(
                "cannot resume the download of {}: the server answered with {} instead of \
                 the rest of the content, so the resource changed or does not support ranges",
                redact(&self.url),
                response.status()
            )));
        }
        let content_range = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let (start, total) = parse_content_range(content_range).ok_or_else(|| {
            Error::invalid_response(format!(
                "cannot resume the download of {}: invalid Content-Range `{content_range}`",
                redact(&self.url)
            ))
        })?;
        let total_matches = match (self.total, total) {
            (Some(expected), Some(actual)) => expected == actual,
            _ => true,
        };
        if start != self.received || !total_matches {
            return Err(Error::invalid_response(format!(
                "cannot resume the download of {}: asked for bytes from {} of {:?}, got \
                 Content-Range `{content_range}`",
                redact(&self.url),
                self.received,
                self.total
            )));
        }
        Ok(response)
    }
}

/// Parses `bytes <start>-<end>/<total or *>` into the start and the total length.
fn parse_content_range(value: &str) -> Option<(u64, Option<u64>)> {
    let range = value.trim().strip_prefix("bytes ")?;
    let (range, total) = range.split_once('/')?;
    let (start, _end) = range.split_once('-')?;
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse().ok()?),
    };
    Some((start.trim().parse().ok()?, total))
}

/// Sends a GET for `url` and returns its body as a reader, decoded according to the
/// response's `Content-Encoding` and then decompressed with `compression`.
///
/// Fails for URLs that are not http or https. Retries connection failures, timeouts and
/// server errors (5xx) per `retry_config`, and resumes the body after such a failure if the
/// server supports byte ranges (see `ResumableBody`). Errors name the URL without its query
/// string, credentials or fragment.
pub async fn get_url_stream_reader(
    url: &str,
    compression: Compression,
    retry_config: RetryConfig,
) -> crate::Result<Box<dyn AsyncRead + Send + Unpin>> {
    open_url_stream(http_client()?, url, compression, retry_config).await
}

async fn open_url_stream(
    client: reqwest::Client,
    url: &str,
    compression: Compression,
    retry_config: RetryConfig,
) -> crate::Result<Box<dyn AsyncRead + Send + Unpin>> {
    let url = parse_url(url)?;
    let mut retry_state = RetryState::new(retry_config.clone());
    let response = loop {
        match send(&client, &url, None).await {
            Ok(response) => break response,
            Err(e) => {
                let (e, info, duration) = retry_state.should_retry(e)?;
                tracing::info!(
                    "retrying GET of {} after {:?} (reason: {:?}): {}",
                    redact(&url),
                    duration,
                    info.reason,
                    e
                );
                tokio::time::sleep(duration).await;
            }
        }
    };
    let coding = content_coding(response.headers())?;
    let body = ResumableBody::new(client, url, response, retry_config).into_stream();
    let decoded = with_decoder(coding, StreamReader::new(body));
    Ok(with_decoder(
        compression,
        BufReader::with_capacity(64 * 1024, decoded),
    ))
}

/// Parses the config of `get_url_stream`: a JSON object whose only allowed keys are the
/// retry settings (`max_retries`, `retry_timeout_secs`, `initial_backoff_ms`,
/// `max_backoff_ms`, `backoff_exp_base`). A null config means the defaults.
fn parse_url_stream_config(config: *const RawConfig) -> crate::Result<RetryConfig> {
    if config.is_null() {
        return Ok(RetryConfig::default());
    }
    let mut map = unsafe { &*config }.as_map()?;
    let retry_config = parse_retry_config(&mut map)?;
    if !map.is_empty() {
        let mut keys: Vec<_> = map.into_keys().collect();
        keys.sort();
        return Err(Error::invalid_config(format!(
            "unknown get_url_stream config keys: {}",
            keys.join(", ")
        )));
    }
    Ok(retry_config)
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
        let retry_config = parse_url_stream_config(config)?;
        // On the calling thread, so that the caller's `SSL_CERT_FILE` applies.
        let client = http_client()?;
        Ok((client, url, compression, retry_config))
    },
    state,
    async move {
        let (client, url, compression, retry_config) = state;
        open_url_stream(client, &url, compression, retry_config).await
    },
    url: *const c_char,
    decompress: *const c_char,
    config: *const RawConfig
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_range_parsing() {
        assert_eq!(parse_content_range("bytes 10-19/20"), Some((10, Some(20))));
        assert_eq!(parse_content_range("bytes 10-19/*"), Some((10, None)));
        assert_eq!(parse_content_range("bytes */20"), None);
        assert_eq!(parse_content_range("items 10-19/20"), None);
    }

    #[test]
    fn redaction_drops_credentials_query_and_fragment() {
        let url = Url::parse("https://user:pw@example.com/a/b.csv?sig=secret#frag").unwrap();
        assert_eq!(redact(&url), "https://example.com/a/b.csv");
    }

    #[test]
    fn resume_needs_byte_ranges_and_a_strong_validator() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut map = HeaderMap::new();
            for (k, v) in pairs {
                map.append(*k, HeaderValue::from_static(v));
            }
            map
        };
        assert_eq!(resume_validator(&headers(&[("etag", "\"v1\"")])), None);
        assert_eq!(
            resume_validator(&headers(&[("accept-ranges", "bytes"), ("etag", "\"v1\"")])),
            Some(HeaderValue::from_static("\"v1\""))
        );
        assert_eq!(
            resume_validator(&headers(&[("accept-ranges", "none"), ("etag", "\"v1\"")])),
            None
        );
        let date = "Wed, 21 Oct 2015 07:28:00 GMT";
        assert_eq!(
            resume_validator(&headers(&[
                ("accept-ranges", "bytes"),
                ("etag", "W/\"v1\""),
                ("last-modified", date)
            ])),
            Some(HeaderValue::from_static(date))
        );
        assert_eq!(
            resume_validator(&headers(&[
                ("accept-ranges", "bytes"),
                ("etag", "W/\"v1\"")
            ])),
            None
        );
    }

    #[test]
    fn content_codings() {
        let coding = |v: &'static str| {
            let mut map = HeaderMap::new();
            map.insert(CONTENT_ENCODING, HeaderValue::from_static(v));
            content_coding(&map).map_err(|e| e.to_string())
        };
        assert!(matches!(
            content_coding(&HeaderMap::new()),
            Ok(Compression::None)
        ));
        assert!(matches!(coding("identity"), Ok(Compression::None)));
        assert!(matches!(coding("GZIP"), Ok(Compression::Gzip)));
        assert!(matches!(coding("deflate"), Ok(Compression::Zlib)));
        assert!(matches!(coding("br"), Err(e) if e.contains("unsupported Content-Encoding")));
        assert!(coding("gzip, gzip").is_err());
    }

    #[test]
    fn only_http_urls() {
        assert!(parse_url("https://example.com/x").is_ok());
        assert!(parse_url("http://example.com/x").is_ok());
        for url in ["s3://bucket/x", "file:///etc/passwd", "not a url"] {
            assert!(parse_url(url).is_err(), "{url}");
        }
    }
}
