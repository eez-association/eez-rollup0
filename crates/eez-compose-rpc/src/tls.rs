//! Mutual TLS on `compose.v1`. The sequencer accepts only composers whose
//! certificate chains to the CA it trusts for clients; a composer accepts only
//! a sequencer whose certificate chains to the CA it trusts and names the
//! URL's host. Both use rustls, the sequencer with the ring provider.

use std::{
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tokio::{net::TcpStream, sync::mpsc};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self, RootCertStore, ServerConfig,
        crypto::{CryptoProvider, ring},
        pki_types::{CertificateDer, PrivateKeyDer, pem, pem::PemObject as _},
        server::WebPkiClientVerifier,
        sign::CertifiedKey,
    },
    server::TlsStream,
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::transport::{Certificate, ClientTlsConfig, Identity, server::TcpIncoming};
use tracing::{Level, event};

/// How long an accepted connection has to finish its TLS handshake. A peer
/// that sends nothing, as a port scan does, is dropped after it.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// How the link between a composer and its sequencer is secured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkSecurity {
    Plaintext,
    MutualTls,
}

impl fmt::Display for LinkSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Plaintext => "plaintext",
            Self::MutualTls => "mutual TLS",
        })
    }
}

/// The PEM files of one side of the link.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsFiles {
    /// The CA the other side's certificate must chain to.
    pub ca: PathBuf,
    /// This side's certificate chain, its own certificate first.
    pub certificate: PathBuf,
    /// The private key of this side's certificate.
    pub key: PathBuf,
}

/// A TLS file that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("{}: {error}", path.display())]
    Read { path: PathBuf, error: io::Error },
    #[error("{}: {error}", path.display())]
    Pem { path: PathBuf, error: pem::Error },
    #[error("{}: no certificate in it", path.display())]
    NoCertificate { path: PathBuf },
    #[error("{}: no private key in it", path.display())]
    NoKey { path: PathBuf },
    #[error("{}: not a usable CA certificate: {error}", path.display())]
    Ca { path: PathBuf, error: rustls::Error },
    #[error(
        "the certificate in {} and the key in {} do not go together: {error}",
        certificate.display(),
        key.display()
    )]
    Identity {
        certificate: PathBuf,
        key: PathBuf,
        error: rustls::Error,
    },
}

/// The certificate chain and private key of one side.
type ChainAndKey = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

impl TlsFiles {
    /// The CA's certificates as trust anchors, and this side's certificate
    /// chain and key, checked to belong together under `provider`.
    fn load(&self, provider: &CryptoProvider) -> Result<(RootCertStore, ChainAndKey), TlsError> {
        let mut roots = RootCertStore::empty();
        for certificate in certificates(&self.ca)? {
            roots.add(certificate).map_err(|error| TlsError::Ca {
                path: self.ca.clone(),
                error,
            })?;
        }
        let key =
            PrivateKeyDer::from_pem_slice(&read(&self.key)?).map_err(|error| match error {
                pem::Error::NoItemsFound => TlsError::NoKey {
                    path: self.key.clone(),
                },
                error => TlsError::Pem {
                    path: self.key.clone(),
                    error,
                },
            })?;
        let chain = certificates(&self.certificate)?;
        CertifiedKey::from_der(chain.clone(), key.clone_key(), provider)
            .map_err(|error| self.identity_error(error))?;
        Ok((roots, (chain, key)))
    }

    fn identity_error(&self, error: rustls::Error) -> TlsError {
        TlsError::Identity {
            certificate: self.certificate.clone(),
            key: self.key.clone(),
            error,
        }
    }
}

fn read(path: &Path) -> Result<Vec<u8>, TlsError> {
    fs::read(path).map_err(|error| TlsError::Read {
        path: path.to_owned(),
        error,
    })
}

/// Every certificate in the PEM file at `path`; at least one.
fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let certificates = CertificateDer::pem_slice_iter(&read(path)?)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| TlsError::Pem {
            path: path.to_owned(),
            error,
        })?;
    if certificates.is_empty() {
        return Err(TlsError::NoCertificate {
            path: path.to_owned(),
        });
    }
    Ok(certificates)
}

/// The sequencer's TLS: its certificate and key, and the CA every composer's
/// certificate must chain to. A composer without such a certificate is
/// refused at the handshake; a peer that does not finish its handshake within
/// [`HANDSHAKE_TIMEOUT`] is dropped.
#[derive(Clone)]
pub struct ServerTls {
    acceptor: TlsAcceptor,
}

impl fmt::Debug for ServerTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTls").finish_non_exhaustive()
    }
}

impl ServerTls {
    /// Reads and checks `files`: `ca` is the CA composers' certificates must
    /// chain to, `certificate` and `key` are the sequencer's.
    ///
    /// # Errors
    ///
    /// A file cannot be read or holds no usable certificate or key, or the
    /// key is not the certificate's.
    pub fn load(files: &TlsFiles) -> Result<Self, TlsError> {
        let provider = Arc::new(ring::default_provider());
        let (roots, (chain, key)) = files.load(&provider)?;
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .expect("a verifier builds from at least one root and no revocation lists");
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("ring supports the default protocol versions")
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .map_err(|error| files.identity_error(error))?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    /// The connections of `incoming` whose TLS handshake succeeds within
    /// [`HANDSHAKE_TIMEOUT`], each handshake in its own task. A failed one is
    /// logged at DEBUG and dropped.
    pub(crate) fn handshakes(
        &self,
        mut incoming: TcpIncoming,
    ) -> ReceiverStream<io::Result<TlsStream<TcpStream>>> {
        let acceptor = self.acceptor.clone();
        let (accepted, stream) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Some(tcp) = tokio::select! {
                () = accepted.closed() => None,
                tcp = incoming.next() => tcp,
            } {
                let tcp = match tcp {
                    Ok(tcp) => tcp,
                    // An accept error goes to the server as it is.
                    Err(error) => {
                        let _ = accepted.send(Err(error)).await;
                        continue;
                    }
                };
                let (acceptor, accepted) = (acceptor.clone(), accepted.clone());
                tokio::spawn(async move {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                        Ok(Ok(tls)) => {
                            let _ = accepted.send(Ok(tls)).await;
                        }
                        failed => event!(
                            name: "eez.sequencer.composer.handshake_failed",
                            Level::DEBUG,
                            event_name = "eez.sequencer.composer.handshake_failed",
                            ?failed,
                            "dropped a connection whose TLS handshake failed or timed out",
                        ),
                    }
                });
            }
        });
        ReceiverStream::new(stream)
    }
}

/// A composer's TLS: the CA the sequencer's certificate must chain to, and
/// the certificate and key this composer presents.
#[derive(Clone)]
pub struct ClientTls {
    config: ClientTlsConfig,
}

impl fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls").finish_non_exhaustive()
    }
}

impl ClientTls {
    /// Reads and checks `files`: `ca` is the CA the sequencer's certificate
    /// must chain to, `certificate` and `key` are this composer's.
    ///
    /// # Errors
    ///
    /// A file cannot be read or holds no usable certificate or key, or the
    /// key is not the certificate's.
    pub fn load(files: &TlsFiles) -> Result<Self, TlsError> {
        files.load(&ring::default_provider())?;
        let config = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(read(&files.ca)?))
            .identity(Identity::from_pem(
                read(&files.certificate)?,
                read(&files.key)?,
            ));
        Ok(Self { config })
    }

    pub(crate) fn config(&self) -> ClientTlsConfig {
        self.config.clone()
    }
}
