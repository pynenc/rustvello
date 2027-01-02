//! The bytes of a connection: encrypted when there is a secret, else in clear. Without a
//! secret a keeper only listens on its own machine.
//!
//! TLS 1.3 without certificates, so there is nothing to set up. A process that listens
//! makes a key of its own, and whoever connects takes any key. So TLS alone does not say
//! who is there: the proofs of the greeting do. They cover [`Ends::bound`], which only the
//! two ends of one TLS session know. Somebody in the middle has two sessions with two
//! values, and the proof for one of them is wrong in the other.

use std::io::{self, ErrorKind};
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use aws_lc_rs::signature::Ed25519KeyPair;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::Resumption;
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::crypto::{verify_tls13_signature_with_raw_key, WebPkiSupportedAlgorithms};
use rustls::pki_types::{
    CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime,
};
use rustls::server::{AlwaysResolvesServerRawPublicKeys, NoServerSessionStorage};
use rustls::sign::CertifiedKey;
use rustls::version::TLS13;
use rustls::{
    ClientConfig, DigitallySignedStruct, InconsistentKeys, ServerConfig, SignatureScheme,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, ReadHalf, WriteHalf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

use super::secret::Secret;

/// The first bytes of TLS. A greeting in clear begins with its length, and with these it
/// would be 790 bytes long: no address of a keeper is.
const TLS: [u8; 2] = [0x16, 0x03];
/// The first byte came without the second one: look again after so long.
const AGAIN: Duration = Duration::from_millis(10);
/// What [`Ends::bound`] is for. Another use would need a label of its own.
const LABEL: &[u8] = b"EXPORTER-celler-greeting";

/// A value that only the two ends of one TLS session know.
pub(super) type Bound = [u8; 32];

/// Both directions of a connection.
pub(super) struct Ends {
    pub from: Incoming,
    pub to: Outgoing,
    /// Zeros in clear.
    pub bound: Bound,
}

impl Ends {
    pub fn clear(stream: TcpStream) -> Self {
        let (from, to) = stream.into_split();
        Self {
            from: Incoming::Clear(from),
            to: Outgoing::Clear(to),
            bound: [0; 32],
        }
    }

    fn tls(stream: TlsStream<TcpStream>, bound: Bound) -> Self {
        let (from, to) = tokio::io::split(stream);
        Self {
            from: Incoming::Tls(from),
            to: Outgoing::Tls(to),
            bound,
        }
    }
}

/// For the side that connected: TLS when there is a secret.
pub(super) async fn begin(stream: TcpStream, secret: &Secret) -> io::Result<Ends> {
    if secret.is_none() {
        return Ok(Ends::clear(stream));
    }
    let config = CONNECTS.clone().map_err(io::Error::other)?;
    // rustls wants a name. It is not sent, and the keeper has none to compare it with.
    let name = ServerName::from(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let stream = TlsConnector::from(config).connect(name, stream).await?;
    let (_, session) = stream.get_ref();
    let bound = session
        .export_keying_material([0; 32], LABEL, None)
        .map_err(io::Error::other)?;
    Ok(Ends::tls(stream.into(), bound))
}

/// For the side that listens, when the other one begins with TLS ([`is_tls`]).
pub(super) async fn accept(stream: TcpStream) -> io::Result<Ends> {
    let config = LISTENS.clone().map_err(io::Error::other)?;
    let stream = TlsAcceptor::from(config).accept(stream).await?;
    let (_, session) = stream.get_ref();
    let bound = session
        .export_keying_material([0; 32], LABEL, None)
        .map_err(io::Error::other)?;
    Ok(Ends::tls(stream.into(), bound))
}

/// Whether the side that connected begins with TLS. Its bytes stay where they are.
pub(super) async fn is_tls(stream: &TcpStream) -> io::Result<bool> {
    loop {
        let mut first = [0; TLS.len()];
        let n = stream.peek(&mut first).await?;
        if n != 1 || first[0] != TLS[0] {
            return Ok(first == TLS);
        }
        // `peek` does not wait for more than is there.
        tokio::time::sleep(AGAIN).await;
    }
}

/// One for all connections that this process opens.
static CONNECTS: LazyLock<Result<Arc<ClientConfig>, rustls::Error>> = LazyLock::new(connects);
/// One for all that come in, with the key of this process.
static LISTENS: LazyLock<Result<Arc<ServerConfig>, rustls::Error>> = LazyLock::new(listens);

fn connects() -> Result<Arc<ClientConfig>, rustls::Error> {
    // Named here: a program can have two providers, and then rustls knows no usual one.
    let provider = Arc::new(default_provider());
    let any = AnyKey(provider.signature_verification_algorithms);
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(any))
        .with_no_client_auth();
    config.enable_sni = false;
    config.resumption = Resumption::disabled();
    Ok(Arc::new(config))
}

fn listens() -> Result<Arc<ServerConfig>, rustls::Error> {
    let provider = Arc::new(default_provider());
    let made = Ed25519KeyPair::generate().and_then(|pair| pair.to_pkcs8v1());
    let made = made.map_err(|_| rustls::Error::FailedToGetRandomBytes)?;
    let made = PrivatePkcs8KeyDer::from(made.as_ref().to_vec());
    let key = provider.key_provider.load_private_key(made.into())?;
    let public = key.public_key().ok_or(InconsistentKeys::Unknown)?;
    // The bare key stands where a certificate would (RFC 7250).
    let public = CertificateDer::from(public.to_vec());
    let shown = Arc::new(CertifiedKey::new(vec![public], key));
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&TLS13])?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(shown)));
    // Nobody comes back to an old session: each connection has its own greeting.
    config.send_tls13_tickets = 0;
    config.session_storage = Arc::new(NoServerSessionStorage {});
    Ok(Arc::new(config))
}

/// Takes every key, but only from somebody who has it: the signature counts.
#[derive(Debug)]
struct AnyKey(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for AnyKey {
    fn verify_server_cert(
        &self,
        _key: &CertificateDer<'_>,
        _more: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _key: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("only TLS 1.3 is used".to_owned()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        key: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let key = SubjectPublicKeyInfoDer::from(key.as_ref());
        verify_tls13_signature_with_raw_key(message, &key, signature, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// What the other side says.
pub(crate) enum Incoming {
    Clear(OwnedReadHalf),
    Tls(ReadHalf<TlsStream<TcpStream>>),
}

/// What this side says.
pub(crate) enum Outgoing {
    Clear(OwnedWriteHalf),
    Tls(WriteHalf<TlsStream<TcpStream>>),
}

impl AsyncRead for Incoming {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(from) => Pin::new(from).poll_read(cx, bytes),
            Self::Tls(from) => match Pin::new(from).poll_read(cx, bytes) {
                // A process that is killed does not end its TLS session. That is an end as
                // in clear: a message says how long it is, so a cut one is seen anyway.
                Poll::Ready(Err(error)) if error.kind() == ErrorKind::UnexpectedEof => {
                    Poll::Ready(Ok(()))
                }
                read => read,
            },
        }
    }
}

impl AsyncWrite for Outgoing {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Clear(to) => Pin::new(to).poll_write(cx, bytes),
            Self::Tls(to) => Pin::new(to).poll_write(cx, bytes),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(to) => Pin::new(to).poll_flush(cx),
            Self::Tls(to) => Pin::new(to).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(to) => Pin::new(to).poll_shutdown(cx),
            Self::Tls(to) => Pin::new(to).poll_shutdown(cx),
        }
    }
}
