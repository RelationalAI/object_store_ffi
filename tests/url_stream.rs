//! Tests of `get_url_stream_reader` against local HTTP and HTTPS servers whose replies each
//! test scripts.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use common::*;
use object_store_ffi::Compression;

/// The certificate of every HTTPS server in this test process. Clients trust it through
/// `SSL_CERT_FILE`, set once before any client is built.
fn shared_cert() -> &'static TestCert {
    static CERT: OnceLock<TestCert> = OnceLock::new();
    CERT.get_or_init(|| {
        let cert = TestCert::generate("url_stream");
        unsafe { std::env::set_var("SSL_CERT_FILE", &cert.pem_path) };
        cert
    })
}

async fn start(tls: bool, handler: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> Server {
    let cert = shared_cert();
    start_server(tls.then_some(cert), handler).await
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

fn range_start(request: &Request) -> Option<usize> {
    let range = request.headers.get("range")?;
    range
        .strip_prefix("bytes=")?
        .strip_suffix('-')?
        .parse()
        .ok()
}

#[tokio::test]
async fn streams_a_large_body_over_https_with_post_quantum_key_exchange() {
    let body = data(5 * 1024 * 1024 + 17);
    let served = body.clone();
    let server = start(true, move |_| ok(served.clone())).await;

    let received = get(&server.url("/data.csv"), Compression::None, no_retries())
        .await
        .unwrap();
    assert!(
        received == body,
        "received {} bytes, expected {}",
        received.len(),
        body.len()
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/data.csv");
    assert_eq!(requests[0].headers["accept-encoding"], "identity");
    assert!(requests[0].headers["user-agent"].starts_with("object_store_ffi/"));
}

#[tokio::test]
async fn plain_http_works() {
    let server = start(false, |_| ok("plain")).await;
    let received = get(&server.url("/x"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(received, b"plain");
}

#[tokio::test]
async fn follows_redirects_but_not_from_https_to_http() {
    let plain = start(false, |_| ok("insecure")).await;
    let insecure_target = plain.url("/target");
    let server = start(true, move |request| match request.path.as_str() {
        "/moved" => Reply::Full {
            status: 302,
            headers: vec![header("Location", "/target")],
            body: vec![],
        },
        "/downgrade" => Reply::Full {
            status: 302,
            headers: vec![header("Location", &insecure_target)],
            body: vec![],
        },
        "/target" => ok("secure"),
        _ => status(404),
    })
    .await;

    let received = get(&server.url("/moved"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(received, b"secure");

    let err = get(&server.url("/downgrade"), Compression::None, no_retries())
        .await
        .unwrap_err();
    assert!(err.contains("from https to http"), "{err}");
    assert!(plain.requests().is_empty());
}

#[tokio::test]
async fn retries_server_errors() {
    let count = Arc::new(Mutex::new(0));
    let counter = Arc::clone(&count);
    let server = start(false, move |_| {
        let mut count = counter.lock().unwrap();
        *count += 1;
        if *count < 3 {
            status(503)
        } else {
            ok("finally")
        }
    })
    .await;

    let received = get(&server.url("/flaky"), Compression::None, fast_retries())
        .await
        .unwrap();
    assert_eq!(received, b"finally");
    assert_eq!(server.requests().len(), 3);
}

#[tokio::test]
async fn client_errors_are_not_retried_and_errors_hide_the_query_string() {
    let server = start(false, |_| status(404)).await;

    let err = get(
        &server.url("/missing.csv?sig=secret"),
        Compression::None,
        fast_retries(),
    )
    .await
    .unwrap_err();
    assert!(err.contains("404"), "{err}");
    assert!(err.contains("/missing.csv"), "{err}");
    assert!(!err.contains("secret"), "{err}");
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn resumes_an_interrupted_download_with_if_range() {
    let body = data(3 * 1024 * 1024);
    let served = body.clone();
    let server = start(false, move |request| {
        let headers = vec![header("Accept-Ranges", "bytes"), header("ETag", "\"v1\"")];
        match range_start(request) {
            None => Reply::Truncated {
                headers,
                body: served.clone(),
                sent: 1024 * 1024,
            },
            Some(start)
                if request.headers.get("if-range").map(String::as_str) == Some("\"v1\"") =>
            {
                let mut headers = headers;
                headers.push(header(
                    "Content-Range",
                    &format!("bytes {start}-{}/{}", served.len() - 1, served.len()),
                ));
                Reply::Full {
                    status: 206,
                    headers,
                    body: served[start..].to_vec(),
                }
            }
            Some(_) => status(400),
        }
    })
    .await;

    let received = get(&server.url("/big.csv"), Compression::None, fast_retries())
        .await
        .unwrap();
    assert!(
        received == body,
        "received {} bytes, expected {}",
        received.len(),
        body.len()
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    let resumed_at = range_start(&requests[1]).unwrap();
    assert!(
        resumed_at > 0 && resumed_at <= 1024 * 1024,
        "resumed at {resumed_at}"
    );
}

#[tokio::test]
async fn interrupted_download_fails_without_range_support() {
    let server = start(false, |_| Reply::Truncated {
        headers: vec![],
        body: data(1024 * 1024),
        sent: 1000,
    })
    .await;

    let err = get(&server.url("/big.csv"), Compression::None, fast_retries())
        .await
        .unwrap_err();
    assert_eq!(server.requests().len(), 1, "{err}");
}

#[tokio::test]
async fn interrupted_download_fails_if_the_resource_changed() {
    let server = start(false, |request| {
        let headers = vec![header("Accept-Ranges", "bytes"), header("ETag", "\"v1\"")];
        match range_start(request) {
            None => Reply::Truncated {
                headers,
                body: data(1024 * 1024),
                sent: 1000,
            },
            // The resource changed, so the server ignores the range and sends everything.
            Some(_) => Reply::Full {
                status: 200,
                headers: vec![header("ETag", "\"v2\"")],
                body: data(2000),
            },
        }
    })
    .await;

    let err = get(&server.url("/big.csv"), Compression::None, fast_retries())
        .await
        .unwrap_err();
    assert!(err.contains("cannot resume"), "{err}");
}

#[tokio::test]
async fn decodes_content_encoding_and_decompresses_on_request() {
    let text = b"a,b\n1,2\n".repeat(1000);
    let compressed = gzip(&text);
    let served = compressed.clone();
    let server = start(false, move |request| match request.path.as_str() {
        "/file.csv.gz" => ok(served.clone()),
        "/encoded.csv" => Reply::Full {
            status: 200,
            headers: vec![header("Content-Encoding", "gzip")],
            body: served.clone(),
        },
        "/brotli.csv" => Reply::Full {
            status: 200,
            headers: vec![header("Content-Encoding", "br")],
            body: vec![1, 2, 3],
        },
        _ => status(404),
    })
    .await;

    let raw = get(&server.url("/file.csv.gz"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(raw, compressed);
    let decompressed = get(&server.url("/file.csv.gz"), Compression::Gzip, no_retries())
        .await
        .unwrap();
    assert_eq!(decompressed, text);
    let decoded = get(&server.url("/encoded.csv"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(decoded, text);
    let err = get(&server.url("/brotli.csv"), Compression::None, no_retries())
        .await
        .unwrap_err();
    assert!(err.contains("unsupported Content-Encoding"), "{err}");
}

#[tokio::test]
async fn only_http_and_https_urls_are_accepted() {
    for url in ["s3://bucket/key", "file:///etc/passwd"] {
        let err = get(url, Compression::None, no_retries()).await.unwrap_err();
        assert!(err.contains("unsupported url scheme"), "{url}: {err}");
    }
}

#[tokio::test]
async fn resumes_a_content_encoded_body_at_offsets_of_the_encoded_bytes() {
    let text = data(1024 * 1024);
    let encoded = gzip(&text);
    let served = encoded.clone();
    let server = start(false, move |request| {
        let headers = vec![
            header("Content-Encoding", "gzip"),
            header("Accept-Ranges", "bytes"),
            header("ETag", "\"v1\""),
        ];
        match range_start(request) {
            None => Reply::Truncated {
                headers,
                body: served.clone(),
                sent: served.len() / 2,
            },
            Some(start) if start < served.len() => {
                let mut headers = headers;
                headers.push(header(
                    "Content-Range",
                    &format!("bytes {start}-{}/{}", served.len() - 1, served.len()),
                ));
                Reply::Full {
                    status: 206,
                    headers,
                    body: served[start..].to_vec(),
                }
            }
            Some(_) => status(416),
        }
    })
    .await;

    let received = get(
        &server.url("/encoded.bin"),
        Compression::None,
        fast_retries(),
    )
    .await
    .unwrap();
    assert!(received == text, "received {} bytes", received.len());
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert!(range_start(&requests[1]).unwrap() <= encoded.len() / 2);
}
