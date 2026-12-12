use std::fs::File;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream as ServerTlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::error::{Result, RustMqError};

#[derive(Debug, Clone)]
pub struct TlsServerOptions {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    /// Optional PEM CA bundle enabling mutual TLS (client certificate verification).
    pub client_ca_path: Option<PathBuf>,
    pub alpn_protocols: Vec<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct TlsClientOptions {
    pub ca_cert_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
    pub alpn_protocols: Vec<Vec<u8>>,
}

/// Unified async stream abstracting plain TCP and server-side TLS streams so protocol handlers
/// share one code path for both plain and encrypted listeners (AMQP/AMQPS, Remoting/TLS, Raft/mTLS).
pub enum TransportStream {
    Plain(TcpStream),
    ServerTls(Box<ServerTlsStream<TcpStream>>),
}

impl TransportStream {
    pub fn plain(stream: TcpStream) -> Self {
        Self::Plain(stream)
    }

    pub fn server_tls(stream: ServerTlsStream<TcpStream>) -> Self {
        Self::ServerTls(Box::new(stream))
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, Self::ServerTls(_))
    }

    /// Extracts a collision-resistant SHA-256 certificate fingerprint identity (`x509:sha256:<64-hex>`)
    /// when mutual TLS authenticated a peer certificate.
    pub fn peer_cert_fingerprint(&self) -> Option<String> {
        match self {
            Self::Plain(_) => None,
            Self::ServerTls(tls) => {
                let (_, server_conn) = tls.get_ref();
                let certs = server_conn.peer_certificates()?;
                let first = certs.first()?;
                Some(cert_der_fingerprint(first.as_ref()))
            }
        }
    }
}

/// Computes the canonical `x509:sha256:<64-lowercase-hex>` authentication identity for a DER certificate.
pub fn cert_der_fingerprint(der: &[u8]) -> String {
    format!("x509:sha256:{}", crate::sha256_hex(der))
}

impl AsyncRead for TransportStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::ServerTls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TransportStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::ServerTls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::ServerTls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::ServerTls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn ensure_crypto_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).map_err(|e| {
        RustMqError::Config(format!("failed to open TLS certificate '{}': {e}", path.display()))
    })?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            RustMqError::Config(format!("failed to parse PEM certs '{}': {e}", path.display()))
        })?;
    if certs.is_empty() {
        return Err(RustMqError::Config(format!(
            "no PEM certificates found in '{}'",
            path.display()
        )));
    }
    Ok(certs)
}

pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path).map_err(|e| {
        RustMqError::Config(format!("failed to open TLS private key '{}': {e}", path.display()))
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| {
            RustMqError::Config(format!("failed to parse PEM private key '{}': {e}", path.display()))
        })?
        .ok_or_else(|| {
            RustMqError::Config(format!("no private key found in '{}'", path.display()))
        })
}

pub fn build_tls_acceptor(opts: &TlsServerOptions) -> Result<TlsAcceptor> {
    ensure_crypto_provider();
    let certs = load_certs(&opts.cert_path)?;
    let key = load_private_key(&opts.key_path)?;

    let provider = ring_provider();
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| RustMqError::Config(format!("TLS protocol version error: {e}")))?;

    let mut cfg = if let Some(ca_path) = &opts.client_ca_path {
        let mut root_store = RootCertStore::empty();
        for cert in load_certs(ca_path)? {
            root_store
                .add(cert)
                .map_err(|e| RustMqError::Config(format!("invalid client CA cert: {e}")))?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider)
            .build()
            .map_err(|e| RustMqError::Config(format!("failed to build mTLS verifier: {e}")))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| RustMqError::Config(format!("invalid server TLS cert/key: {e}")))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| RustMqError::Config(format!("invalid server TLS cert/key: {e}")))?
    };

    if !opts.alpn_protocols.is_empty() {
        cfg.alpn_protocols = opts.alpn_protocols.clone();
    }

    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

pub fn build_tls_connector(opts: &TlsClientOptions) -> Result<TlsConnector> {
    ensure_crypto_provider();
    let mut root_store = RootCertStore::empty();
    if let Some(ca_path) = &opts.ca_cert_path {
        for cert in load_certs(ca_path)? {
            root_store
                .add(cert)
                .map_err(|e| RustMqError::Config(format!("invalid CA cert: {e}")))?;
        }
    }

    let builder = ClientConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| RustMqError::Config(format!("TLS client protocol error: {e}")))?
        .with_root_certificates(root_store);

    let mut cfg = match (&opts.client_cert_path, &opts.client_key_path) {
        (Some(cert_p), Some(key_p)) => {
            let certs = load_certs(cert_p)?;
            let key = load_private_key(key_p)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| RustMqError::Config(format!("invalid client mTLS cert/key: {e}")))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(RustMqError::Config(
                "TLS client_cert_path and client_key_path must either both be set or both be omitted"
                    .into(),
            ));
        }
    };

    if !opts.alpn_protocols.is_empty() {
        cfg.alpn_protocols = opts.alpn_protocols.clone();
    }

    Ok(TlsConnector::from(Arc::new(cfg)))
}

pub fn server_name_from_host(host: &str) -> Result<ServerName<'static>> {
    ServerName::try_from(host.to_owned())
        .map_err(|e| RustMqError::Config(format!("invalid TLS server name '{host}': {e}")))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use rcgen::generate_simple_self_signed;
    use tempfile::tempdir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::{
        TlsClientOptions, TlsServerOptions, TransportStream, build_tls_acceptor,
        build_tls_connector, server_name_from_host,
    };

    #[tokio::test]
    async fn tls_acceptor_and_connector_roundtrip() {
        let dir = tempdir().unwrap();
        let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        fs::write(&cert_path, certified.cert.pem()).unwrap();
        fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

        let acceptor = build_tls_acceptor(&TlsServerOptions {
            cert_path: cert_path.clone(),
            key_path,
            client_ca_path: None,
            alpn_protocols: Vec::new(),
        })
        .unwrap();
        let connector = build_tls_connector(&TlsClientOptions {
            ca_cert_path: Some(cert_path),
            client_cert_path: None,
            client_key_path: None,
            alpn_protocols: Vec::new(),
        })
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(tcp).await.unwrap();
            let mut stream = TransportStream::server_tls(tls);
            assert!(stream.is_tls());
            let mut buf = [0u8; 5];
            stream.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"hello");
            stream.write_all(b"world").await.unwrap();
            stream.flush().await.unwrap();
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut client = connector
            .connect(server_name_from_host("localhost").unwrap(), tcp)
            .await
            .unwrap();
        client.write_all(b"hello").await.unwrap();
        client.flush().await.unwrap();
        let mut reply = [0u8; 5];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"world");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mtls_uses_sha256_fingerprint_and_rejects_partial_client_auth_config() {
        let dir = tempdir().unwrap();
        let certified = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        fs::write(&cert_path, certified.cert.pem()).unwrap();
        fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

        // Partial client auth config (cert without key, or key without cert) must fail fast.
        assert!(
            build_tls_connector(&TlsClientOptions {
                ca_cert_path: Some(cert_path.clone()),
                client_cert_path: Some(cert_path.clone()),
                client_key_path: None,
                alpn_protocols: Vec::new(),
            })
            .is_err()
        );
        assert!(
            build_tls_connector(&TlsClientOptions {
                ca_cert_path: Some(cert_path.clone()),
                client_cert_path: None,
                client_key_path: Some(key_path.clone()),
                alpn_protocols: Vec::new(),
            })
            .is_err()
        );

        let acceptor = build_tls_acceptor(&TlsServerOptions {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
            client_ca_path: Some(cert_path.clone()),
            alpn_protocols: Vec::new(),
        })
        .unwrap();
        let connector = build_tls_connector(&TlsClientOptions {
            ca_cert_path: Some(cert_path.clone()),
            client_cert_path: Some(cert_path),
            client_key_path: Some(key_path),
            alpn_protocols: Vec::new(),
        })
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(tcp).await.unwrap();
            let stream = TransportStream::server_tls(tls);
            let fp = stream.peer_cert_fingerprint().expect("mTLS peer cert fingerprint");
            assert!(
                fp.starts_with("x509:sha256:") && fp.len() == "x509:sha256:".len() + 64,
                "peer cert identity must use 256-bit SHA-256 fingerprint, got {fp}"
            );
        });

        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut client = connector
            .connect(server_name_from_host("localhost").unwrap(), tcp)
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        server.await.unwrap();
    }
}
