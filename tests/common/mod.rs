//! A local HTTP(S) server whose replies each test scripts, and helpers for the tests of
//! `get_url_stream_reader`.
#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use object_store::RetryConfig;
use object_store_ffi::{get_url_stream_reader, Compression};
use rustls::crypto::{aws_lc_rs, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Debug)]
pub struct Request {
    pub path: String,
    /// Header names in lower case.
    pub headers: HashMap<String, String>,
}

pub enum Reply {
    /// A complete response. `Content-Length` is added.
    Full {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// Announces `body.len()` bytes in `Content-Length`, sends the first `sent` of them and
    /// closes the connection.
    Truncated {
        headers: Vec<(String, String)>,
        body: Vec<u8>,
        sent: usize,
    },
}

pub fn ok(body: impl Into<Vec<u8>>) -> Reply {
    Reply::Full {
        status: 200,
        headers: vec![],
        body: body.into(),
    }
}

pub fn status(status: u16) -> Reply {
    Reply::Full {
        status,
        headers: vec![],
        body: format!("status {status}").into_bytes(),
    }
}

pub fn header(name: &str, value: &str) -> (String, String) {
    (name.to_string(), value.to_string())
}

type Handler = Arc<dyn Fn(&Request) -> Reply + Send + Sync>;

pub struct Server {
    addr: SocketAddr,
    tls: bool,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Server {
    pub fn url(&self, path: &str) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        let host = if self.tls {
            "localhost".to_string()
        } else {
            self.addr.ip().to_string()
        };
        format!("{scheme}://{host}:{}{path}", self.addr.port())
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

/// A self-signed certificate for `localhost`, also written to a PEM file for clients to
/// trust through `SSL_CERT_FILE`.
pub struct TestCert {
    cert: CertificateDer<'static>,
    key_der: Vec<u8>,
    pub pem_path: PathBuf,
}

impl TestCert {
    pub fn generate(name: &str) -> TestCert {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let pem_path = std::env::temp_dir().join(format!(
            "object_store_ffi_{name}_{}.pem",
            std::process::id()
        ));
        std::fs::write(&pem_path, cert.cert.pem()).unwrap();
        TestCert {
            cert: cert.cert.der().clone(),
            key_der: cert.key_pair.serialize_der(),
            pem_path,
        }
    }
}

/// A TLS 1.3 acceptor whose only key exchange group is the hybrid X25519MLKEM768, so a
/// client without post-quantum key exchange fails the handshake.
fn hybrid_only_acceptor(cert: &TestCert) -> TlsAcceptor {
    let provider = CryptoProvider {
        kx_groups: vec![aws_lc_rs::kx_group::X25519MLKEM768],
        ..aws_lc_rs::default_provider()
    };
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_der.clone()));
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.clone()], key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// Starts a server on localhost: plain HTTP, or with `cert` HTTPS that accepts the hybrid
/// X25519MLKEM768 key exchange only.
pub async fn start_server(
    cert: Option<&TestCert>,
    handler: impl Fn(&Request) -> Reply + Send + Sync + 'static,
) -> Server {
    let handler: Handler = Arc::new(handler);
    let tls = cert.is_some();
    let acceptor = cert.map(hybrid_only_acceptor);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(vec![]));
    let recorded = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let handler = Arc::clone(&handler);
            let recorded = Arc::clone(&recorded);
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                match acceptor {
                    Some(acceptor) => {
                        let Ok(tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        serve(tls, handler, recorded).await
                    }
                    None => serve(tcp, handler, recorded).await,
                }
            });
        }
    });
    Server {
        addr,
        tls,
        requests,
    }
}

async fn serve(
    mut io: impl AsyncRead + AsyncWrite + Unpin,
    handler: Handler,
    recorded: Arc<Mutex<Vec<Request>>>,
) {
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        match io.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => head.extend_from_slice(&buf[..n]),
        }
    }
    let head = String::from_utf8_lossy(&head).to_string();
    let mut lines = head.split("\r\n");
    let path = lines.next().unwrap().split(' ').nth(1).unwrap().to_string();
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let request = Request { path, headers };
    recorded.lock().unwrap().push(request.clone());

    let (status, headers, body, sent) = match handler(&request) {
        Reply::Full {
            status,
            headers,
            body,
        } => {
            let sent = body.len();
            (status, headers, body, sent)
        }
        Reply::Truncated {
            headers,
            body,
            sent,
        } => (200, headers, body, sent),
    };
    let mut response = format!(
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    let _ = io.write_all(response.as_bytes()).await;
    let _ = io.write_all(&body[..sent]).await;
    let _ = io.flush().await;
    if sent == body.len() {
        let _ = io.shutdown().await;
    }
    // Otherwise drop the connection without closing it cleanly.
}

pub fn fast_retries() -> RetryConfig {
    let mut config = RetryConfig::default();
    config.max_retries = 3;
    config.retry_timeout = Duration::from_secs(10);
    config.backoff.init_backoff = Duration::from_millis(1);
    config.backoff.max_backoff = Duration::from_millis(10);
    config
}

pub fn no_retries() -> RetryConfig {
    let mut config = fast_retries();
    config.max_retries = 0;
    config
}

pub async fn get(
    url: &str,
    compression: Compression,
    retry: RetryConfig,
) -> Result<Vec<u8>, String> {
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

/// Deterministic bytes that do not repeat with a short period.
pub fn data(len: usize) -> Vec<u8> {
    let mut state = 0x9e3779b97f4a7c15u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
