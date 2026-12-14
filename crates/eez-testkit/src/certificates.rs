//! Certificates for tests of the composer-sequencer link's mutual TLS,
//! generated when the test runs.

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};

/// A certificate authority that issues test certificates.
pub struct CertificateAuthority {
    certificate: rcgen::Certificate,
    key: KeyPair,
}

/// A certificate and its private key, as PEM.
#[derive(Clone, Debug)]
pub struct IssuedCertificate {
    pub certificate: String,
    pub key: String,
}

/// What a certificate authenticates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Usage {
    /// A TLS server: the sequencer.
    Server,
    /// A TLS client: a composer.
    Client,
}

/// When a certificate is valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Validity {
    /// From 1975 to 4096.
    Current,
    /// Through the end of 2000 only.
    Expired,
}

impl CertificateAuthority {
    /// A self-signed CA named `name`.
    pub fn new(name: &str) -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("no names to parse");
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().expect("generate a CA key");
        let certificate = params.self_signed(&key).expect("self-sign the CA");
        Self { certificate, key }
    }

    /// The CA's certificate, as PEM.
    pub fn pem(&self) -> String {
        self.certificate.pem()
    }

    /// A certificate for `usage` on `names`, each a host name or an IP
    /// address, valid as `validity` says.
    pub fn issue(&self, usage: Usage, names: &[&str], validity: Validity) -> IssuedCertificate {
        let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
        let mut params = CertificateParams::new(names).expect("valid names");
        params
            .distinguished_name
            .push(DnType::CommonName, format!("{usage:?}"));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![match usage {
            Usage::Server => ExtendedKeyUsagePurpose::ServerAuth,
            Usage::Client => ExtendedKeyUsagePurpose::ClientAuth,
        }];
        if validity == Validity::Expired {
            params.not_before = rcgen::date_time_ymd(2000, 1, 1);
            params.not_after = rcgen::date_time_ymd(2000, 12, 31);
        }
        let key = KeyPair::generate().expect("generate a key");
        let certificate = params
            .signed_by(&key, &self.certificate, &self.key)
            .expect("sign the certificate");
        IssuedCertificate {
            certificate: certificate.pem(),
            key: key.serialize_pem(),
        }
    }
}
