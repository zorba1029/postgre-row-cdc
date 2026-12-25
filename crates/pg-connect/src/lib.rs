//! How every program of this repository opens a connection to PostgreSQL: the URL, the
//! two parameters of it that the driver does not take, and TLS (notes/v0.8-spec.md 3.6).
//!
//! `sslmode` is `disable` (also when it is absent), `require` (encrypted, the server's
//! certificate is not checked) or `verify-full` (the certificate must be signed by an
//! authority of `sslrootcert`, or of the public ones when there is no `sslrootcert`, and
//! must name the host). The driver knows only the first two and no `sslrootcert`, so both
//! are taken out of the URL here. Everything else the driver takes is left to it, the
//! settings of the TCP connection among them (`keepalives_idle`, `tcp_user_timeout`, ...).
use anyhow::{bail, ensure, Context, Result};
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider},
    pki_types::{pem::PemObject, CertificateDer, ServerName, UnixTime},
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use std::{path::PathBuf, sync::Arc};
pub use tokio_postgres_rustls::MakeRustlsConnect;

/// How much of the connection is protected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Disable,
    /// Encrypted. Whoever answers at the address is believed.
    Require,
    /// Encrypted, and the server proved that it is the host of the URL.
    VerifyFull,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Mode::Disable => "disable",
            Mode::Require => "require",
            Mode::VerifyFull => "verify-full",
        }
    }
}

/// What a URL says about TLS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tls {
    pub mode: Mode,
    /// A file of certificates (PEM) of the authorities that are trusted.
    pub root: Option<PathBuf>,
}

/// `%XX` of a URL's value.
fn decoded(value: &str) -> Result<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let hex = value
                .get(at + 1..at + 3)
                .context("a % without two digits")?;
            out.push(u8::from_str_radix(hex, 16).context("a % without two hex digits")?);
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).context("not UTF-8")
}

/// Takes `sslmode` and `sslrootcert` out of a connection string: the string the driver
/// gets, which says only whether TLS is used, and what was asked for.
pub fn split(url: &str) -> Result<(String, Tls)> {
    let is_url = url.starts_with("postgres://") || url.starts_with("postgresql://");
    // A URL has its parameters after `?`, joined by `&`; the other form is `name=value`
    // separated by spaces.
    let (head, parameters, joint) = match (is_url, url.split_once('?')) {
        (true, Some((head, parameters))) => (head, parameters, '&'),
        (true, None) => (url, "", '&'),
        (false, _) => ("", url, ' '),
    };
    let (mut mode, mut root, mut kept) = (None, None, vec![]);
    for parameter in parameters.split(joint).filter(|p| !p.is_empty()) {
        let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        let value = || match is_url {
            true => decoded(value).with_context(|| format!("{name} of the connection string")),
            false => Ok(value.trim_matches('\'').to_owned()),
        };
        match name {
            "sslmode" => mode = Some(value()?),
            "sslrootcert" => root = Some(PathBuf::from(value()?)),
            _ => kept.push(parameter),
        }
    }
    let mode = match mode.as_deref() {
        None | Some("disable") => Mode::Disable,
        Some("require") => Mode::Require,
        Some("verify-full") => Mode::VerifyFull,
        Some(other) => bail!(
            "sslmode={other}: disable, require (encrypted, the server is not checked) or \
             verify-full (the server's certificate is checked against sslrootcert)"
        ),
    };
    ensure!(
        root.is_none() || mode == Mode::VerifyFull,
        "sslrootcert is given and sslmode is {}: the certificate is only checked with \
         sslmode=verify-full",
        mode.name()
    );
    // The driver's own default is to try TLS and to go on without it: always say which.
    kept.push(match mode {
        Mode::Disable => "sslmode=disable",
        Mode::Require | Mode::VerifyFull => "sslmode=require",
    });
    let parameters = kept.join(&joint.to_string());
    let url = match is_url {
        true => format!("{head}?{parameters}"),
        false => parameters,
    };
    Ok((url, Tls { mode, root }))
}

/// Believes any certificate: `sslmode=require` of PostgreSQL's own client. The signatures
/// of the handshake are still checked.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The authorities a certificate may be signed by.
fn roots(tls: &Tls) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    let Some(file) = &tls.root else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        return Ok(roots);
    };
    let name = file.display();
    let certificates = CertificateDer::pem_file_iter(file)
        .map_err(|e| anyhow::anyhow!("sslrootcert {name} cannot be read: {e}"))?;
    for certificate in certificates {
        let certificate =
            certificate.map_err(|e| anyhow::anyhow!("sslrootcert {name} cannot be read: {e}"))?;
        roots
            .add(certificate)
            .with_context(|| format!("a certificate of sslrootcert {name}"))?;
    }
    ensure!(!roots.is_empty(), "sslrootcert {name} holds no certificate");
    Ok(roots)
}

/// The TLS side of a connection. The driver does not use it when the string it was given
/// says `sslmode=disable`.
pub fn connector(tls: &Tls) -> Result<MakeRustlsConnect> {
    // ring, as the replication client uses (pgwire-replication): one implementation for
    // every connection of a program. rustls marks it as lacking post-quantum key exchange.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .context("TLS versions")?;
    let config = match tls.mode {
        Mode::VerifyFull => builder
            .with_root_certificates(roots(tls)?)
            .with_no_client_auth(),
        Mode::Disable | Mode::Require => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)))
            .with_no_client_auth(),
    };
    Ok(MakeRustlsConnect::new(config))
}

/// What a connection string says: the driver's configuration and the TLS side to connect
/// with (`config.connect(tls)`).
pub fn open(url: &str) -> Result<(tokio_postgres::Config, MakeRustlsConnect)> {
    let (url, tls) = split(url)?;
    // Not the driver's error with the string in it: the string holds the password.
    let config = url
        .parse()
        .map_err(|e: tokio_postgres::Error| anyhow::anyhow!("invalid connection string: {e}"))?;
    Ok((config, connector(&tls)?))
}

/// Whether a cause of a failed connection is the TLS handshake itself: a certificate that
/// is not accepted, a server that speaks something else. Trying again gives the same.
pub fn tls_failure(cause: &(dyn std::error::Error + 'static)) -> bool {
    cause.is::<rustls::Error>()
        || cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
            .is_some_and(|inner| inner.is::<rustls::Error>())
}

/// A connection of the blocking driver.
pub fn client(url: &str) -> Result<postgres::Client> {
    let (config, tls) = open(url)?;
    Ok(postgres::Config::from(config).connect(tls)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_two_parameters_are_taken_out_and_the_rest_is_kept() {
        let (url, tls) = split("postgresql://u:p@h:5/d").unwrap();
        assert_eq!(url, "postgresql://u:p@h:5/d?sslmode=disable");
        assert_eq!(tls.mode, Mode::Disable);

        let (url, tls) = split(
            "postgres://u@h/d?keepalives_idle=30&sslmode=verify-full&sslrootcert=%2Fetc%2Fca.pem",
        )
        .unwrap();
        assert_eq!(url, "postgres://u@h/d?keepalives_idle=30&sslmode=require");
        assert_eq!(tls.mode, Mode::VerifyFull);
        assert_eq!(tls.root, Some(PathBuf::from("/etc/ca.pem")));

        let (url, tls) = split("host=h user=u sslmode=require").unwrap();
        assert_eq!(url, "host=h user=u sslmode=require");
        assert_eq!(tls.mode, Mode::Require);
    }

    #[test]
    fn what_is_not_one_of_the_three_modes_is_refused() {
        for mode in ["prefer", "allow", "verify-ca", "on"] {
            let error = split(&format!("postgresql://u@h/d?sslmode={mode}")).unwrap_err();
            assert!(error.to_string().contains("verify-full"), "{error}");
        }
        // A certificate that would not be looked at.
        assert!(split("postgresql://u@h/d?sslmode=require&sslrootcert=/ca.pem").is_err());
        assert!(split("postgresql://u@h/d?sslrootcert=/ca.pem").is_err());
    }

    #[test]
    fn a_missing_certificate_file_is_an_error_before_anything_is_opened() {
        let error = open("postgresql://u@h/d?sslmode=verify-full&sslrootcert=/no/such/ca.pem")
            .map(|_| ())
            .unwrap_err();
        assert!(error.to_string().contains("/no/such/ca.pem"), "{error}");
        open("postgresql://u:secret@h/d?sslmode=require").unwrap();
        // The driver's error does not repeat the string.
        let error = open("postgresql://u:secret@h/d?nonsense=1")
            .map(|_| ())
            .unwrap_err();
        assert!(!format!("{error:#}").contains("secret"), "{error:#}");
    }
}
