//! A local HTTP(S) server for the tests. It answers each request with the bytes a handler
//! returns, then closes the connection.
#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use rustls::crypto::{aws_lc_rs, CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::NamedGroup;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

/// A self-signed certificate for `localhost`, also written to a PEM file for clients to
/// trust through `SSL_CERT_FILE`.
pub struct TestCert {
    der: CertificateDer<'static>,
    key: Vec<u8>,
    pub pem_path: PathBuf,
}

impl TestCert {
    pub fn new(name: &str) -> TestCert {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let pem_path = std::env::temp_dir().join(format!(
            "object_store_ffi_{name}_{}.pem",
            std::process::id()
        ));
        std::fs::write(&pem_path, cert.cert.pem()).unwrap();
        TestCert {
            der: cert.cert.der().clone(),
            key: cert.key_pair.serialize_der(),
            pem_path,
        }
    }
}

pub struct Server {
    pub port: u16,
    requests: Arc<Mutex<Vec<String>>>,
    groups: Arc<Mutex<Vec<NamedGroup>>>,
}

impl Server {
    /// The heads of the requests so far.
    pub fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    /// The key exchange group of each TLS connection so far.
    pub fn groups(&self) -> Vec<NamedGroup> {
        self.groups.lock().unwrap().clone()
    }
}

/// Starts a server on localhost. With `tls`, it speaks TLS 1.3 only, with the given key
/// exchange groups only, so a client that supports none of them fails its handshake. Of the
/// groups the client sent a key share for, it takes the first in this list.
pub async fn start(
    tls: Option<(&TestCert, Vec<&'static dyn SupportedKxGroup>)>,
    handler: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static,
) -> Server {
    let acceptor = tls.map(|(cert, kx_groups)| {
        let provider = CryptoProvider {
            kx_groups,
            ..aws_lc_rs::default_provider()
        };
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key.clone()));
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.der.clone()], key)
            .unwrap();
        TlsAcceptor::from(Arc::new(config))
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(Mutex::new(vec![]));
    let groups = Arc::new(Mutex::new(vec![]));
    let (recorded, negotiated) = (requests.clone(), groups.clone());
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (acceptor, recorded, handler) =
                (acceptor.clone(), recorded.clone(), handler.clone());
            let negotiated = negotiated.clone();
            tokio::spawn(async move {
                let respond = move |head: &str| {
                    recorded.lock().unwrap().push(head.to_string());
                    handler(head)
                };
                match acceptor {
                    Some(acceptor) => {
                        if let Ok(tls) = acceptor.accept(tcp).await {
                            let group = tls.get_ref().1.negotiated_key_exchange_group();
                            negotiated.lock().unwrap().extend(group.map(|g| g.name()));
                            serve(tls, respond).await
                        }
                    }
                    None => serve(tcp, respond).await,
                }
            });
        }
    });
    Server {
        port,
        requests,
        groups,
    }
}

async fn serve(mut io: impl AsyncRead + AsyncWrite + Unpin, respond: impl FnOnce(&str) -> Vec<u8>) {
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        match io.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let _ = io
        .write_all(&respond(&String::from_utf8_lossy(&head)))
        .await;
    let _ = io.shutdown().await;
}

/// A complete response, with `Content-Length`.
pub fn response(status: &str, headers: &[&str], body: &[u8]) -> Vec<u8> {
    let mut head = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n", body.len());
    for header in headers {
        head.push_str(header);
        head.push_str("\r\n");
    }
    head.push_str("Connection: close\r\n\r\n");
    [head.as_bytes(), body].concat()
}
