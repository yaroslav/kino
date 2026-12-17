//! rustls acceptor construction. Cert/key inputs are either file paths or
//! inline PEM (detected by the `-----BEGIN` marker), so test fixtures never
//! need temp files. Errors never echo the key input: it may be key material
//! that lost its BEGIN line, or whose line breaks did.

use std::sync::Arc;

use tokio_rustls::rustls::pki_types::pem::{self, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{Error, InconsistentKeys, ServerConfig};
use tokio_rustls::TlsAcceptor;

/// `input` itself when it is inline PEM, else the file it names; `what`
/// is what the error calls it.
fn pem_bytes(input: &str, what: &str) -> Result<Vec<u8>, String> {
    if input.contains("-----BEGIN") {
        return Ok(input.as_bytes().to_vec());
    }
    std::fs::read(input).map_err(|e| {
        format!("{what} is neither inline PEM (no -----BEGIN line) nor a readable file: {e}")
    })
}

/// What is wrong with a PEM, minus the payload pki-types attaches: the line
/// or label at fault, which is the whole PEM once its line breaks are gone.
fn malformed(what: &str, error: pem::Error) -> String {
    match error {
        pem::Error::MissingSectionEnd { .. } | pem::Error::IllegalSectionStart { .. } => format!(
            "{what} PEM is malformed (a BEGIN or END line is missing or broken); check its \
             line breaks, which an environment variable often turns into spaces or literal \\n"
        ),
        pem::Error::Base64Decode(_) => format!("{what} PEM is not valid base64"),
        _ => format!("{what} PEM is invalid"),
    }
}

pub fn build_acceptor(cert: &str, key: &str, http2: bool) -> Result<TlsAcceptor, String> {
    // A certificate is public, so its path is named; one with a line break
    // is a PEM body that lost its BEGIN line, not a path.
    let cert_name = if cert.contains('\n') {
        "certificate".to_string()
    } else {
        format!("certificate {cert}")
    };
    let cert_pem = pem_bytes(cert, &cert_name)?;
    let certs = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| malformed("certificate", e))?;
    if certs.is_empty() {
        return Err("no certificates found in PEM".to_string());
    }

    let key_pem = pem_bytes(key, "private key")?;
    // The first RSA (PKCS#1), EC (SEC1) or PKCS#8 key; other sections are skipped.
    let key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|e| match e {
        pem::Error::NoItemsFound => "no private key found in PEM".to_string(),
        e => malformed("private key", e),
    })?;

    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| match e {
            Error::InconsistentKeys(InconsistentKeys::KeyMismatch) => {
                "private key does not match the certificate".to_string()
            }
            e => format!("TLS config rejected: {e}"),
        })?;
    // Preference order matters: h2 first, so an HTTP/2-capable client
    // negotiates it; a client offering only http/1.1 still matches.
    config.alpn_protocols = if http2 {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    } else {
        vec![b"http/1.1".to_vec()]
    };
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// A TLS server and client for tests: an acceptor for a fixture cert,
/// and a connector that takes any certificate (the fixture is CA-flagged,
/// which webpki refuses as an end-entity cert).
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use tokio_rustls::rustls::client::danger::{
        HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
    };
    use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use tokio_rustls::rustls::{ClientConfig, DigitallySignedStruct, Error, SignatureScheme};
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    pub const CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBfjCCASWgAwIBAgIUTs9+cVJSzJjy4TSi9YLEd+i4KiIwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MDYxMDE3MjUzNVoYDzIxMjYwNTE3
MTcyNTM1WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQCgKc2l0PwJW5CAWzp8uW8iIIaGaPkWJ2lRijROyX9v7f8aSQlb6kE
wKhI8kG8SbeUc+zbKkzGgRXNaZHY/mAao1MwUTAdBgNVHQ4EFgQUsHZa6iIl6Xho
+EWK6t2Fy9sWAnYwHwYDVR0jBBgwFoAUsHZa6iIl6Xho+EWK6t2Fy9sWAnYwDwYD
VR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNHADBEAiBZM27gueoioJ9YPb+310NI
vdrY8C5A0QufP/Y1Bm0OrgIgQz+pJX47iTdoINM49gX/6ekLZgmfjwzilJK37E4z
gw8=
-----END CERTIFICATE-----";

    pub const KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgSlcfB39H6lv5IqYe
Q+daLGVt9Bf/i5bf+OnLUKcaZYahRANCAAQCgKc2l0PwJW5CAWzp8uW8iIIaGaPk
WJ2lRijROyX9v7f8aSQlb6kEwKhI8kG8SbeUc+zbKkzGgRXNaZHY/mAa
-----END PRIVATE KEY-----";

    /// An acceptor for the fixture cert, offering h2 when `http2` is.
    pub fn acceptor(http2: bool) -> TlsAcceptor {
        super::build_acceptor(CERT, KEY, http2).expect("valid PEM")
    }

    /// A connector that offers `alpn` and trusts any server.
    pub fn connector(alpn: &[&[u8]]) -> TlsConnector {
        let provider = tokio_rustls::rustls::crypto::ring::default_provider();
        let verifier = AcceptAny(provider.signature_verification_algorithms);
        let mut client = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();
        client.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
        TlsConnector::from(Arc::new(client))
    }

    /// The fixture's name.
    pub fn localhost() -> ServerName<'static> {
        ServerName::try_from("localhost").expect("server name")
    }

    #[derive(Debug)]
    struct AcceptAny(WebPkiSupportedAlgorithms);

    impl ServerCertVerifier for AcceptAny {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.supported_schemes()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::build_acceptor;
    use super::testing::{acceptor, connector, localhost, CERT, KEY};

    /// A valid SEC1 key that is not the fixture cert's.
    const OTHER_KEY: &str = "-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIOo6jBlr2AI7At4MDDNyTBGuZzs2/bINDFtVnmzonWyPoAoGCCqGSM49
AwEHoUQDQgAEA+JQ27MClKLKlHBUJBnvhE/oTs/Rprte86+rzrZpPhG42OvYEcFi
NktSlOBj7ixDNRPkse9jwErqywFM7TJUOg==
-----END EC PRIVATE KEY-----";

    const KEY_PATH: &str = "/nonexistent/key.pem";

    /// Whether `error` holds 16 bytes in a row of a key's base64 lines or path,
    /// as text or as the decimal list a pki-types error debug-prints them as.
    fn echoes_a_key(error: &str) -> bool {
        [KEY, OTHER_KEY, KEY_PATH]
            .iter()
            .flat_map(|key| key.lines().filter(|line| !line.starts_with("-----")))
            .flat_map(|line| line.as_bytes().windows(16))
            .any(|run| {
                let listed = format!("{run:?}");
                error.contains(std::str::from_utf8(run).expect("ASCII"))
                    || error.contains(listed.trim_matches(['[', ']']))
            })
    }

    /// Every refusal names its problem, and none echoes key input: a key
    /// whose line breaks became spaces or literal `\n` is one PEM line, and a
    /// bare base64 body (no BEGIN line) is read as a path.
    #[test]
    fn pem_that_cannot_make_an_acceptor_is_refused_saying_why_without_echoing_the_key() {
        let garbage = "-----BEGIN PRIVATE KEY-----\ngarbage\n-----END PRIVATE KEY-----";
        let spaced = KEY.replace('\n', " ");
        let escaped = KEY.replace('\n', "\\n");
        let bare = KEY
            .lines()
            .filter(|line| !line.starts_with("-----"))
            .collect::<Vec<_>>()
            .join("\n");
        #[rustfmt::skip] // One row per refused cert and key.
        let refused = [
            ("/nonexistent/cert.pem", KEY_PATH, "certificate /nonexistent/cert.pem is neither"),
            (CERT, KEY_PATH, "private key is neither inline PEM"),
            (KEY, KEY, "no certificates found"),
            (CERT, CERT, "no private key found"),
            (CERT, garbage, "TLS config rejected"),
            (CERT, &spaced, "private key PEM is malformed"),
            (CERT, &escaped, "private key PEM is malformed"),
            (CERT, &bare, "private key is neither inline PEM"),
            (CERT, OTHER_KEY, "private key does not match the certificate"),
        ];
        for (cert, key, says) in refused {
            let error = build_acceptor(cert, key, true).err();
            let error = error.unwrap_or_else(|| panic!("{says}: built"));
            assert!(error.contains(says), "{says}: {error}");
            assert!(!echoes_a_key(&error), "{says}: echoes the key: {error}");
        }
    }

    /// A real rustls handshake over an in-memory pipe, its client offering HTTP/1.1 first: the
    /// server's order chooses, so h2 while http2 is on. The client skips certificate
    /// verification: ALPN is under test here, not the trust chain.
    #[tokio::test]
    async fn the_handshake_chooses_h2_over_http11_only_while_http2_is_on() {
        for (http2, chosen) in [(true, &b"h2"[..]), (false, &b"http/1.1"[..])] {
            let acceptor = acceptor(http2);
            let (client_io, server_io) = tokio::io::duplex(16 * 1024);
            let server = tokio::spawn(async move { acceptor.accept(server_io).await });
            let client = connector(&[b"http/1.1", b"h2"])
                .connect(localhost(), client_io)
                .await
                .expect("client handshake");
            let server = server.await.expect("join").expect("server handshake");
            assert_eq!(client.get_ref().1.alpn_protocol(), Some(chosen), "{http2}");
            assert_eq!(server.get_ref().1.alpn_protocol(), Some(chosen), "{http2}");
        }
    }
}
