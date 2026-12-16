use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use compio::buf::{BufResult, IoBuf, IoBufMut};
use compio::io::{AsyncRead, AsyncWrite};
use compio::net::{TcpListener, TcpStream};
use compio_tls::{TlsAcceptor, TlsStream};
use futures_util::future::LocalBoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::{AsyncWriteExt, FutureExt};
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
type SecureStream = TlsStream<TcpStream>;
type Accept = LocalBoxFuture<'static, io::Result<(TcpStream, SocketAddr)>>;
type Handshake = LocalBoxFuture<'static, (io::Result<SecureStream>, SocketAddr)>;

enum ListenerEvent {
    Connection,
    Handshake,
}

pub(crate) struct TlsRead(futures_util::io::ReadHalf<SecureStream>);

impl AsyncRead for TlsRead {
    async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
        let result = futures_util::AsyncReadExt::read(&mut self.0, buf.ensure_init()).await;
        let result = match result {
            Ok(length) => {
                unsafe { buf.advance_to(length) };
                Ok(length)
            }
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(0),
            Err(error) => Err(error),
        };
        BufResult(result, buf)
    }
}

pub(crate) struct TlsWrite {
    inner: futures_util::io::WriteHalf<SecureStream>,
    flush_error: Option<io::Error>,
}

impl AsyncWrite for TlsWrite {
    async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
        if let Err(error) = self.flush().await {
            return BufResult(Err(error), buf);
        }

        let result = self.inner.write(buf.as_init()).await;
        if result.is_ok() {
            // Keep the buffer leased until TLS drains it. Otherwise compio-io
            // 0.10 can strand new HTTP/2 frames behind a pending flush.
            self.flush_error = self.inner.flush().await.err();
        }
        BufResult(result, buf)
    }

    async fn flush(&mut self) -> io::Result<()> {
        if let Some(error) = &mut self.flush_error {
            // Report the original error once; never replay accepted plaintext.
            return Err(std::mem::replace(error, io::ErrorKind::BrokenPipe.into()));
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.flush().await?;
        self.inner.close().await
    }
}

pub(crate) struct TlsListener {
    inner: TcpListener,
    accepting: Accept,
    acceptor: TlsAcceptor,
    handshakes: FuturesUnordered<Handshake>,
}

impl TlsListener {
    pub(crate) fn new(inner: TcpListener, acceptor: TlsAcceptor) -> Self {
        Self {
            accepting: accepting(inner.clone()),
            inner,
            acceptor,
            handshakes: FuturesUnordered::new(),
        }
    }

    fn queue_handshake(&mut self, stream: TcpStream, address: SocketAddr) {
        let acceptor = self.acceptor.clone();
        self.handshakes.push(
            async move {
                let result =
                    compio::time::timeout(Duration::from_secs(10), acceptor.accept(stream)).await;
                let result = result.unwrap_or_else(|_| {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "API TLS handshake timed out",
                    ))
                });
                (result, address)
            }
            .boxed_local(),
        );
    }
}

impl cyper_axum::Listener for TlsListener {
    type Addr = SocketAddr;
    type Io = (TlsRead, TlsWrite);

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let mut connection = None;
            let mut handshake = None;
            let event = futures_util::future::poll_fn(|context| {
                if let Poll::Ready(Some(result)) = self.handshakes.poll_next_unpin(context) {
                    handshake = Some(result);
                    return Poll::Ready(ListenerEvent::Handshake);
                }
                if let Poll::Ready(result) = self.accepting.as_mut().poll(context) {
                    connection = Some(result);
                    return Poll::Ready(ListenerEvent::Connection);
                }
                Poll::Pending
            })
            .await;
            match event {
                ListenerEvent::Connection => {
                    self.accepting = accepting(self.inner.clone());
                    match connection.expect("connection event has a result") {
                        Ok((stream, address)) => self.queue_handshake(stream, address),
                        Err(error) => handle_accept_error(error).await,
                    }
                }
                ListenerEvent::Handshake => {
                    match handshake.expect("handshake event has a result") {
                        (Ok(stream), address) => {
                            let (read, write) = futures_util::AsyncReadExt::split(stream);
                            let writer = TlsWrite {
                                inner: write,
                                flush_error: None,
                            };
                            return ((TlsRead(read), writer), address);
                        }
                        (Err(error), address) => {
                            tracing::debug!(%error, %address, "API TLS handshake failed");
                        }
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}
fn accepting(listener: TcpListener) -> Accept {
    async move { listener.accept().await }.boxed_local()
}

async fn handle_accept_error(error: io::Error) {
    tracing::warn!(%error, "API listener could not accept a connection");
    compio::time::sleep(Duration::from_secs(1)).await;
}

pub(crate) fn tls_acceptor(cert_path: &Path, key_path: &Path) -> io::Result<TlsAcceptor> {
    let cert_pem = std::fs::read(cert_path)?;
    let key_pem = std::fs::read(key_path)?;
    let certificates = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid_data)?;
    if certificates.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "TLS certificate file contains no certificates",
        ));
    }
    let private_key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(invalid_data)?;
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, private_key)
        .map_err(invalid_data)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

fn invalid_data(error: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}
