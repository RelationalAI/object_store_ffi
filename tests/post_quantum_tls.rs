//! The object store clients prefer the hybrid post-quantum key exchange X25519MLKEM768, and
//! still connect to servers without it.

mod common;

use common::{response, start, TestCert};
use object_store::{path::Path, ObjectStore};
use rustls::crypto::aws_lc_rs::kx_group::{X25519, X25519MLKEM768};
use rustls::crypto::SupportedKxGroup;
use rustls::NamedGroup;

/// GETs an object over TLS from a server with the given key exchange groups, and returns
/// the group of each connection.
async fn get_from_s3_over(kx_groups: Vec<&'static dyn SupportedKxGroup>) -> Vec<NamedGroup> {
    // What `start()` does.
    object_store_ffi::install_default_crypto_provider();
    let cert = TestCert::new("post_quantum_tls");
    let server = start(Some((&cert, kx_groups)), |_| {
        response("200 OK", &[], b"hello")
    })
    .await;
    let store = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(format!("https://localhost:{}", server.port))
        .with_region("us-east-1")
        .with_bucket_name("bucket")
        .with_access_key_id("key")
        .with_secret_access_key("secret")
        .with_client_options(
            object_store::ClientOptions::new().with_allow_invalid_certificates(true),
        )
        .with_retry(object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let object = store.get(&Path::from("object")).await.unwrap();
    assert_eq!(object.bytes().await.unwrap(), &b"hello"[..]);
    server.groups()
}

#[tokio::test]
async fn object_store_client_prefers_the_post_quantum_key_exchange() {
    // A client that supports the hybrid group but does not prefer it sends a key share for
    // X25519 only, and this server then takes X25519.
    let groups = get_from_s3_over(vec![X25519MLKEM768, X25519]).await;
    assert_eq!(groups, [NamedGroup::X25519MLKEM768]);
}

#[tokio::test]
async fn object_store_client_connects_to_classical_only_servers() {
    assert_eq!(get_from_s3_over(vec![X25519]).await, [NamedGroup::X25519]);
}
