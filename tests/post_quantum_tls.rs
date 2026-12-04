//! The object store clients do the hybrid post-quantum key exchange X25519MLKEM768 with a
//! server that supports only that group, and still connect to classical-only servers.

mod common;

use common::{response, start, TestCert};
use object_store::{path::Path, ObjectStore};
use rustls::crypto::aws_lc_rs::kx_group::{X25519, X25519MLKEM768};
use rustls::crypto::SupportedKxGroup;

async fn get_from_s3_over(
    kx_group: &'static dyn SupportedKxGroup,
) -> object_store::Result<Vec<u8>> {
    // What `start()` does.
    object_store_ffi::install_default_crypto_provider();
    let cert = TestCert::new("post_quantum_tls");
    let server = start(Some((&cert, vec![kx_group])), |_| {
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
        .build()?;
    Ok(store
        .get(&Path::from("object"))
        .await?
        .bytes()
        .await?
        .to_vec())
}

#[tokio::test]
async fn object_store_client_does_a_post_quantum_key_exchange() {
    assert_eq!(get_from_s3_over(X25519MLKEM768).await.unwrap(), b"hello");
}

#[tokio::test]
async fn object_store_client_connects_to_classical_only_servers() {
    assert_eq!(get_from_s3_over(X25519).await.unwrap(), b"hello");
}
