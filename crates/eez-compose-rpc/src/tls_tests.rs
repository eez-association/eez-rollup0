//! Mutual TLS on the link: the files and URLs refused before any connect, who
//! gets through the handshake over a real loopback socket, and what never shows
//! in debug output.

use std::{path::PathBuf, sync::Arc, time::Duration};

use alloy_primitives::{Address, B256};
use eez_control_rpc::compose::v1::compose_client::ComposeClient;
use eez_testkit::certificates::{CertificateAuthority, IssuedCertificate, Usage, Validity};
use tokio::time::Instant;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

use crate::client::{CONNECT_TIMEOUT, with_sources};
use crate::support::{Sequencer, WAIT, chain, config, follow, next_head, secret};
use crate::{ClientTls, SequencerClient, SequencerEndpoint, ServerTls, TlsFiles};

/// The certificates of one test, written to its own directory.
struct Certificates {
    dir: tempfile::TempDir,
    ca: CertificateAuthority,
}

impl Certificates {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            ca: CertificateAuthority::new("link CA"),
        }
    }

    fn write(&self, name: &str, pem: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        std::fs::write(&path, pem).unwrap();
        path
    }

    /// Files that trust this test's CA and present `issued`, named `name`.
    fn files(&self, name: &str, issued: &IssuedCertificate) -> TlsFiles {
        TlsFiles {
            ca: self.write("ca.pem", &self.ca.pem()),
            certificate: self.write(&format!("{name}.pem"), &issued.certificate),
            key: self.write(&format!("{name}.key"), &issued.key),
        }
    }

    /// The sequencer's TLS, its certificate for `names`.
    fn server_for(&self, names: &[&str]) -> ServerTls {
        self.server_from(&self.ca, names)
    }

    /// The sequencer's TLS, its certificate for `names` issued by `issuer`.
    fn server_from(&self, issuer: &CertificateAuthority, names: &[&str]) -> ServerTls {
        let issued = issuer.issue(Usage::Server, names, Validity::Current);
        ServerTls::load(&self.files("sequencer", &issued)).unwrap()
    }

    /// A composer's TLS, its certificate issued by `issuer`.
    fn client_from(&self, issuer: &CertificateAuthority, validity: Validity) -> ClientTls {
        let issued = issuer.issue(Usage::Client, &["composer"], validity);
        ClientTls::load(&self.files("composer", &issued)).unwrap()
    }
}

/// A sequencer serving with `tls`.
async fn sequencer(tls: ServerTls) -> Sequencer {
    Sequencer::start_with(WAIT, Arc::new(eez_driver::SystemClock), Some(tls)).await
}

#[tokio::test]
async fn a_composer_with_a_certificate_from_the_ca_follows_the_sequencer() {
    let certificates = Certificates::new();
    let blocks = chain(2);
    let mut sequencer = sequencer(certificates.server_for(&["127.0.0.1"])).await;
    sequencer.publish(&blocks[1]);
    let tls = certificates.client_from(&certificates.ca, Validity::Current);
    let endpoint = SequencerEndpoint::new(&sequencer.url, Some(&tls)).unwrap();
    let client = SequencerClient::new(&[endpoint], sequencer.signer.address(), config());
    let (mut heads, _requests, _task) = follow(client);
    assert_eq!(next_head(&mut heads).await.block.hash(), blocks[1].hash());
}

/// One TLS configuration serves every member, and each member's certificate
/// is checked against its own address's host: a standby first, at `localhost`
/// with a certificate for `localhost` alone, then the ready member at
/// `127.0.0.1` with one for `127.0.0.1` alone.
#[tokio::test]
async fn each_member_is_checked_against_its_own_host() {
    let certificates = Certificates::new();
    let standby = sequencer(certificates.server_for(&["localhost"])).await;
    standby.composer.stand_by();
    let blocks = chain(2);
    let mut ready = sequencer(certificates.server_for(&["127.0.0.1"])).await;
    ready.publish(&blocks[1]);
    let tls = certificates.client_from(&certificates.ca, Validity::Current);
    let members = [
        standby.url.replace("127.0.0.1", "localhost"),
        ready.url.clone(),
    ]
    .map(|url| SequencerEndpoint::new(&url, Some(&tls)).unwrap());
    let client = SequencerClient::new(&members, ready.signer.address(), config());
    let (mut heads, _requests, _task) = follow(client);
    assert_eq!(next_head(&mut heads).await.block.hash(), blocks[1].hash());
}

/// The handshake refuses a composer without a certificate, with one from
/// another CA or an expired one, and a sequencer certificate from another CA
/// or one that does not name the URL's host.
#[tokio::test]
async fn the_handshake_refuses_every_certificate_off_the_rule() {
    let certificates = Certificates::new();
    let other = CertificateAuthority::new("another CA");
    let no_certificate =
        ClientTlsConfig::new().ca_certificate(Certificate::from_pem(certificates.ca.pem()));
    let rows = [
        (
            &certificates.ca,
            &["127.0.0.1"],
            no_certificate,
            "CertificateRequired",
        ),
        (
            &certificates.ca,
            &["127.0.0.1"],
            certificates.client_from(&other, Validity::Current).config(),
            "UnknownCA",
        ),
        (
            &certificates.ca,
            &["127.0.0.1"],
            certificates
                .client_from(&certificates.ca, Validity::Expired)
                .config(),
            "CertificateExpired",
        ),
        (
            &other,
            &["127.0.0.1"],
            certificates
                .client_from(&certificates.ca, Validity::Current)
                .config(),
            "UnknownIssuer",
        ),
        (
            &certificates.ca,
            &["sequencer.example"],
            certificates
                .client_from(&certificates.ca, Validity::Current)
                .config(),
            "not valid for name",
        ),
    ];
    for (issuer, names, client, reason) in rows {
        let sequencer = sequencer(certificates.server_from(issuer, names)).await;
        let channel = Endpoint::from_shared(sequencer.url.clone())
            .unwrap()
            .tls_config(client)
            .unwrap()
            .connect_timeout(Duration::from_secs(2))
            .connect_lazy();
        let mut client = ComposeClient::new(channel);
        let subscribed = client.subscribe(config().subscribe_request(secret(0x1c)));
        let status = tokio::time::timeout(WAIT, subscribed)
            .await
            .expect("the subscription hung")
            .expect_err("subscribed past the handshake");
        let error = with_sources(&status);
        assert!(error.contains(reason), "{reason}: {error}");
    }
}

/// A sequencer that takes the connection and never answers the handshake
/// fails the composer's call once the handshake's time-box runs out.
#[tokio::test]
async fn a_handshake_the_sequencer_never_answers_fails_in_time() {
    use eez_follower::BlockSource as _;

    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", silent.local_addr().unwrap());
    let _accepting = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((tcp, _)) = silent.accept().await {
            held.push(tcp);
        }
    });
    let certificates = Certificates::new();
    let tls = certificates.client_from(&certificates.ca, Validity::Current);
    let endpoint = SequencerEndpoint::new(&url, Some(&tls)).unwrap();
    let client = SequencerClient::new(&[endpoint], Address::ZERO, config());
    let called = client.blocks_back(B256::ZERO, 1);
    let result = tokio::time::timeout(CONNECT_TIMEOUT + Duration::from_secs(1), called)
        .await
        .expect("the call hung on a handshake the sequencer never answers");
    assert!(result.is_err(), "got blocks without a handshake");
}

#[tokio::test]
async fn a_peer_that_sends_nothing_is_dropped_after_the_handshake_timeout() {
    use tokio::io::AsyncReadExt as _;

    let certificates = Certificates::new();
    let sequencer = sequencer(certificates.server_for(&["127.0.0.1"])).await;
    let addr = sequencer.url.trim_start_matches("https://").to_owned();
    let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
    let started = Instant::now();
    let read = tokio::time::timeout(Duration::from_secs(10), silent.read(&mut [0; 1]))
        .await
        .expect("the sequencer kept a silent peer past the handshake timeout");
    assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    assert!(
        started.elapsed() >= Duration::from_secs(4),
        "dropped after {:?}, before the handshake timeout",
        started.elapsed()
    );
}

/// A file that cannot be read, holds no certificate or no key, or holds a key
/// that is not its certificate's is refused when either side loads it, the
/// error naming the file.
#[test]
fn an_unusable_tls_file_is_refused_by_name() {
    let certificates = Certificates::new();
    let issued = certificates
        .ca
        .issue(Usage::Client, &["composer"], Validity::Current);
    let other = certificates
        .ca
        .issue(Usage::Client, &["composer"], Validity::Current);
    let usable = certificates.files("composer", &issued);
    let (ca, certificate, key) = (&usable.ca, &usable.certificate, &usable.key);
    let missing = certificates.dir.path().join("missing.pem");
    let key_only = certificates.write("key-only.pem", &issued.key);
    let certificate_only = certificates.write("certificate-only.key", &issued.certificate);
    let other_key = certificates.write("other.key", &other.key);
    // The CA, certificate and key files of each row, and the file named.
    let rows = [
        ([&missing, certificate, key], &missing),
        ([ca, &key_only, key], &key_only),
        ([ca, certificate, &certificate_only], &certificate_only),
        ([ca, certificate, &other_key], &other_key),
    ];
    for ([ca, certificate, key], named) in rows {
        let files = TlsFiles {
            ca: ca.clone(),
            certificate: certificate.clone(),
            key: key.clone(),
        };
        let named = named.display().to_string();
        for error in [
            ClientTls::load(&files).unwrap_err().to_string(),
            ServerTls::load(&files).unwrap_err().to_string(),
        ] {
            assert!(error.contains(&named), "{named}: {error}");
        }
    }
}

/// An `https` URL without TLS files, TLS files with an `http` URL and an
/// `https` URL whose host is an IPv6 literal are refused before any connect.
#[test]
fn a_url_and_tls_files_that_do_not_go_together_are_refused() {
    let certificates = Certificates::new();
    let tls = certificates.client_from(&certificates.ca, Validity::Current);
    let rows = [
        ("https://127.0.0.1:50051", None, "no TLS files are set"),
        ("http://127.0.0.1:50051", Some(&tls), "the URL is http"),
        ("https://[::1]:50051", Some(&tls), "TLS: "),
    ];
    for (url, tls, says) in rows {
        let error = SequencerEndpoint::new(url, tls).unwrap_err().to_string();
        assert!(error.contains(says), "{url}: {error}");
    }
}

#[test]
fn tls_settings_and_the_secret_print_no_key_material() {
    let certificates = Certificates::new();
    let issued = certificates
        .ca
        .issue(Usage::Client, &["composer"], Validity::Current);
    let files = certificates.files("composer", &issued);
    let key_line = issued.key.lines().nth(1).unwrap().to_owned();
    // The key as Debug prints its bytes.
    let key_bytes = format!("{:?}", issued.key.as_bytes());
    let key_bytes = &key_bytes[1..80];
    let client = ClientTls::load(&files).unwrap();
    let process = secret(0x5a);
    for debug in [
        format!("{client:?}"),
        format!("{:?}", ServerTls::load(&files).unwrap()),
        format!(
            "{:?}",
            SequencerEndpoint::new("https://127.0.0.1:1", Some(&client)).unwrap()
        ),
        format!("{process:?}"),
    ] {
        assert!(!debug.contains(&key_line), "{debug}");
        assert!(!debug.contains("PRIVATE KEY"), "{debug}");
        assert!(!debug.contains(key_bytes), "{debug}");
        assert!(!debug.contains("5a5a5a5a"), "{debug}");
    }
}
