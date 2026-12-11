//! The TLS files of the composer-sequencer link, named in the environment:
//! all three of a side, or none, in which case that side is plaintext.

use std::path::PathBuf;

use eez_compose_rpc::TlsFiles;

use crate::optional_env;

/// The sequencer's variables: the CA every composer's certificate must chain
/// to, and its own certificate chain and key.
pub(crate) const SEQUENCER: [&str; 3] = [
    "EEZ_COMPOSE_TLS_CLIENT_CA",
    "EEZ_COMPOSE_TLS_CERT",
    "EEZ_COMPOSE_TLS_KEY",
];

/// A composer's variables: the CA the sequencer's certificate must chain to,
/// and its own certificate chain and key.
pub(crate) const COMPOSER: [&str; 3] = [
    "EEZ_SEQUENCER_TLS_CA",
    "EEZ_SEQUENCER_TLS_CLIENT_CERT",
    "EEZ_SEQUENCER_TLS_CLIENT_KEY",
];

/// The files the variables `names` (CA, certificate, key) name in the
/// environment.
///
/// # Errors
///
/// Some but not all three are set, or one is not unicode.
pub(crate) fn files_from_env(names: [&str; 3]) -> eyre::Result<Option<TlsFiles>> {
    files(names, optional_env)
}

/// The files `value` gives the variables `names`: all three, or none. An
/// empty value counts as unset.
fn files(
    names: [&str; 3],
    value: impl Fn(&str) -> eyre::Result<Option<String>>,
) -> eyre::Result<Option<TlsFiles>> {
    let mut paths = Vec::new();
    let mut missing = Vec::new();
    for name in names {
        match value(name)?.filter(|value| !value.trim().is_empty()) {
            Some(value) => paths.push(PathBuf::from(value.trim())),
            None => missing.push(name),
        }
    }
    match <[PathBuf; 3]>::try_from(paths) {
        Ok([ca, certificate, key]) => Ok(Some(TlsFiles {
            ca,
            certificate,
            key,
        })),
        Err(_) if missing.len() == names.len() => Ok(None),
        Err(_) => Err(eyre::eyre!(
            "{} not set: mutual TLS on the link needs all of {}, or none of them for plaintext",
            missing.join(" and "),
            names.join(", "),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// All three, none, or a partial set naming what is missing, on either
    /// side; an empty value is unset.
    #[test]
    fn all_three_or_none() {
        for names in [SEQUENCER, COMPOSER] {
            let set = |values: [&'static str; 3]| {
                files(names, move |name| {
                    let at = names.iter().position(|n| *n == name).unwrap();
                    Ok(Some(values[at].to_owned()))
                })
            };
            let all = set(["ca.pem", "cert.pem", "key.pem"]).unwrap().unwrap();
            assert_eq!(all.key, PathBuf::from("key.pem"));
            assert_eq!(set(["", " ", ""]).unwrap(), None);
            let error = set(["ca.pem", "", "key.pem"]).unwrap_err().to_string();
            assert!(
                error.starts_with(&format!("{} not set", names[1])),
                "{error}"
            );
        }
    }
}
