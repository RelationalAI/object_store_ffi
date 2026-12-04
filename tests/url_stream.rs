//! Tests of `get_url_stream_reader` against local HTTP and HTTPS servers.

mod common;

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use common::{response, start, Server, TestCert};
use object_store::RetryConfig;
use object_store_ffi::{get_url_stream_reader, Compression};
use rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768;
use tokio::io::AsyncReadExt;

type Handler = fn(&str) -> Vec<u8>;

/// An HTTPS server that supports only the hybrid post-quantum key exchange. Its certificate
/// is trusted through `SSL_CERT_FILE`, set before the first client is built.
async fn https(handler: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> (Server, String) {
    static CERT: OnceLock<TestCert> = OnceLock::new();
    let cert = CERT.get_or_init(|| {
        let cert = TestCert::new("url_stream");
        unsafe { std::env::set_var("SSL_CERT_FILE", &cert.pem_path) };
        cert
    });
    let server = start(Some((cert, vec![X25519MLKEM768])), handler).await;
    let url = format!("https://localhost:{}", server.port);
    (server, url)
}

async fn http(handler: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> (Server, String) {
    let server = start(None, handler).await;
    let url = format!("http://127.0.0.1:{}", server.port);
    (server, url)
}

async fn get(url: &str, compression: Compression) -> Result<Vec<u8>, String> {
    let mut retry = RetryConfig::default();
    retry.max_retries = 2;
    retry.backoff.init_backoff = Duration::from_millis(1);
    retry.backoff.max_backoff = Duration::from_millis(10);
    let mut reader = get_url_stream_reader(url, compression, retry)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .map_err(|e| e.to_string())?;
    Ok(out)
}

#[tokio::test]
async fn streams_a_large_body_over_https_with_post_quantum_key_exchange() {
    let data: Vec<u8> = (0..4 << 20).map(|i| (i % 251) as u8).collect();
    let body = data.clone();
    let (_server, url) = https(move |_| response("200 OK", &[], &body)).await;
    assert_eq!(
        get(&format!("{url}/data"), Compression::None)
            .await
            .unwrap(),
        data
    );
}

#[tokio::test]
async fn follows_redirects_but_not_from_https_to_http() {
    let (_plain, plain_url) = http(|_| response("200 OK", &[], b"plain")).await;
    assert_eq!(
        get(&format!("{plain_url}/"), Compression::None)
            .await
            .unwrap(),
        b"plain"
    );

    let location = format!("Location: {plain_url}/");
    let (_server, url) = https(move |head| match head.split(' ').nth(1) {
        Some("/moved") => response("301 Moved Permanently", &["Location: /data"], b""),
        Some("/insecure") => response("302 Found", &[location.as_str()], b""),
        _ => response("200 OK", &[], b"data"),
    })
    .await;
    assert_eq!(
        get(&format!("{url}/moved"), Compression::None)
            .await
            .unwrap(),
        b"data"
    );
    let err = get(&format!("{url}/insecure"), Compression::None)
        .await
        .unwrap_err();
    assert!(err.contains("redirect"), "{err}");
}

#[tokio::test]
async fn retries_server_errors_not_client_errors_and_errors_omit_the_url() {
    let attempts = AtomicUsize::new(0);
    let (server, url) = http(move |head| {
        if head.starts_with("GET /missing") {
            response("404 Not Found", &[], b"")
        } else if attempts.fetch_add(1, Ordering::SeqCst) < 2 {
            response("503 Service Unavailable", &[], b"")
        } else {
            response("200 OK", &[], b"ok")
        }
    })
    .await;
    assert_eq!(
        get(&format!("{url}/flaky"), Compression::None)
            .await
            .unwrap(),
        b"ok"
    );
    assert_eq!(server.requests().len(), 3);

    let err = get(&format!("{url}/missing?sig=secret"), Compression::None)
        .await
        .unwrap_err();
    assert!(err.contains("404"), "{err}");
    assert!(
        !err.contains("secret") && !err.contains("/missing"),
        "{err}"
    );
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test]
async fn decodes_gzip_content_encoding_and_decompresses_on_request() {
    let text = b"a,b\n1,2\n".repeat(10_000);
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&text).unwrap();
    let gzipped = encoder.finish().unwrap();
    let (_server, url) = http(move |head| {
        let encoding: &[&str] = if head.starts_with("GET /encoded") {
            &["Content-Encoding: gzip"]
        } else {
            &[]
        };
        response("200 OK", encoding, &gzipped)
    })
    .await;
    assert_eq!(
        get(&format!("{url}/encoded"), Compression::None)
            .await
            .unwrap(),
        text
    );
    assert_eq!(
        get(&format!("{url}/data.gz"), Compression::Gzip)
            .await
            .unwrap(),
        text
    );
}

#[tokio::test]
async fn a_body_cut_short_is_an_error() {
    let truncated: Handler = |_| {
        let mut reply = response("200 OK", &[], &[b'x'; 1000]);
        reply.truncate(reply.len() - 500);
        reply
    };
    let (_server, url) = http(truncated).await;
    assert!(get(&format!("{url}/"), Compression::None).await.is_err());
}

#[tokio::test]
async fn only_http_and_https_urls_are_accepted() {
    for url in ["s3://bucket/x", "file:///etc/passwd", "not a url"] {
        assert!(get(url, Compression::None).await.is_err(), "{url}");
    }
}
