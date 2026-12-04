//! Checks that the TLS clients this library creates can do a post-quantum hybrid key
//! exchange, by connecting to a local TLS 1.3 server that accepts X25519MLKEM768 only.

use std::sync::Arc;

use rustls::crypto::{aws_lc_rs, ring, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

const BODY: &str = "hello";

/// Starts an HTTPS server on localhost whose only supported key exchange group is the
/// hybrid X25519MLKEM768. Returns its port and its (self-signed) certificate.
async fn start_hybrid_only_server() -> (u16, CertificateDer<'static>) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_der = cert.cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));

    let provider = CryptoProvider {
        kx_groups: vec![aws_lc_rs::kx_group::X25519MLKEM768],
        ..aws_lc_rs::default_provider()
    };
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                // A failed handshake is an expected outcome for classical-only clients.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut request = [0u8; 4096];
                let _ = tls.read(&mut request).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    BODY.len(),
                    BODY
                );
                let _ = tls.write_all(response.as_bytes()).await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (port, cert_der)
}

fn url(port: u16) -> String {
    format!("https://localhost:{port}/")
}

#[tokio::test]
async fn clients_negotiate_hybrid_post_quantum_key_exchange() {
    let (port, cert_der) = start_hybrid_only_server().await;
    let root = reqwest::Certificate::from_der(&cert_der).unwrap();

    // Control: a client restricted to the previous provider (ring) cannot connect, which
    // shows that the server really does reject classical key exchange.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der.clone()).unwrap();
    let ring_config =
        rustls::ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    let classical = reqwest::Client::builder()
        .use_preconfigured_tls(ring_config)
        .build()
        .unwrap();
    let err = classical.get(url(port)).send().await.unwrap_err();
    assert!(
        err.is_connect(),
        "expected a failed handshake, got: {err:?}"
    );

    // What `start()` does. From here on, clients are built the way the library builds them:
    // a plain `reqwest::Client` that picks up the process default provider.
    object_store_ffi::install_default_crypto_provider();
    let client = reqwest::Client::builder()
        .add_root_certificate(root)
        .build()
        .unwrap();
    let response = client.get(url(port)).send().await.unwrap();
    assert!(response.status().is_success());
    assert_eq!(response.text().await.unwrap(), BODY);

    // And the same through an `object_store` backend, which builds its own client.
    use object_store::ObjectStore;
    let store = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(format!("https://localhost:{port}"))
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
    let object = store
        .get(&object_store::path::Path::from("object"))
        .await
        .unwrap();
    assert_eq!(object.bytes().await.unwrap(), BODY.as_bytes());
}

#[test]
fn hybrid_group_is_preferred_and_classical_groups_remain() {
    object_store_ffi::install_default_crypto_provider();
    let provider = CryptoProvider::get_default().expect("provider is installed");
    let names: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
    assert_eq!(
        names[0],
        rustls::NamedGroup::X25519MLKEM768,
        "groups: {names:?}"
    );
    // Servers without ML-KEM support must keep working.
    assert!(
        names.contains(&rustls::NamedGroup::X25519),
        "groups: {names:?}"
    );
    assert!(
        names.contains(&rustls::NamedGroup::secp256r1),
        "groups: {names:?}"
    );
}
