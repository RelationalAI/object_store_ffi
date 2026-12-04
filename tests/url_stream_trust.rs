//! A change of `SSL_CERT_FILE` applies to later `get_url_stream_reader` calls. This test
//! changes a process-wide variable, so it has its own test binary.

mod common;

use common::*;
use object_store_ffi::Compression;

#[tokio::test]
async fn ssl_cert_file_applies_to_later_requests() {
    let first = TestCert::generate("trust_first");
    let second = TestCert::generate("trust_second");
    let first_server = start_server(Some(&first), |_| ok("first")).await;
    let second_server = start_server(Some(&second), |_| ok("second")).await;

    unsafe { std::env::set_var("SSL_CERT_FILE", &first.pem_path) };
    let body = get(&first_server.url("/"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(body, b"first");
    let err = get(&second_server.url("/"), Compression::None, no_retries())
        .await
        .unwrap_err();
    assert!(err.contains("certificate"), "{err}");

    unsafe { std::env::set_var("SSL_CERT_FILE", &second.pem_path) };
    let body = get(&second_server.url("/"), Compression::None, no_retries())
        .await
        .unwrap();
    assert_eq!(body, b"second");
}
