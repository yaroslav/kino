//! Accepting connections: the listeners, what a connection holds, and the accept loop's backoff.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use socket2::Socket;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio_util::either::Either;

use super::serve_conn;
use crate::counters::Counted;
use crate::listen::Listener;
use crate::registry::ServerInner;

#[derive(Clone, Copy)]
pub(crate) struct Peer {
    pub remote: SocketAddr,
    pub local: SocketAddr,
}

/// A unix socket's peer is local (127.0.0.1) and has no port, so SERVER_PORT falls back
/// to 80 when the Host header names none.
pub(crate) const UNIX_PEER: Peer = Peer {
    remote: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    local: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 80),
};

/// TCP (optionally behind TLS), or a unix socket for plain HTTP.
pub(crate) enum AsyncListener {
    Tcp(TcpListener),
    Unix(UnixListener),
}

/// An accepted stream, before the protocol layer sees it.
pub(crate) type Conn = Either<TcpStream, UnixStream>;

/// An accepted connection off any runtime, nonblocking: bound for an I/O shard or a worker.
pub(crate) struct StdConn {
    pub(crate) socket: Socket,
    pub(crate) unix: bool,
}

impl StdConn {
    /// Off the runtime that registered `conn`, to which a tokio stream is bound.
    pub(crate) fn detach(conn: Conn) -> std::io::Result<StdConn> {
        let unix = matches!(conn, Either::Right(_));
        let socket = match conn {
            Either::Left(stream) => stream.into_std()?.into(),
            Either::Right(stream) => stream.into_std()?.into(),
        };
        Ok(StdConn { socket, unix })
    }

    pub(crate) fn into_tokio(self) -> std::io::Result<Conn> {
        Ok(if self.unix {
            Either::Right(UnixStream::from_std(self.socket.into())?)
        } else {
            Either::Left(TcpStream::from_std(self.socket.into())?)
        })
    }

    /// What the client sent and nothing read yet, left there (recv_now).
    pub(crate) fn peek(&self, buf: &mut [u8]) -> std::io::Result<usize> {
        super::intake::recv_now(&self.socket, buf, libc::MSG_PEEK)
    }

    /// send(2), for what an inline answer's first write left (WriteBuf::flush); on Linux TCP with
    /// MSG_NOSIGNAL, as std's sends, so a closed peer is EPIPE, not SIGPIPE. That first write
    /// (WriteBuf::write, a sendmsg) sets no flag.
    pub(crate) fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        #[cfg(target_os = "linux")]
        let flags = if self.unix { 0 } else { libc::MSG_NOSIGNAL };
        #[cfg(not(target_os = "linux"))]
        let flags = 0;
        self.socket.send_with_flags(buf, flags)
    }
}

impl AsRawFd for StdConn {
    fn as_raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }
}

pub(crate) struct Accepted<C = Conn> {
    pub conn: C,
    pub peer: Peer,
    pub held: Held,
}

impl AsyncListener {
    pub(crate) fn from_std(listener: Listener) -> std::io::Result<AsyncListener> {
        Ok(match listener {
            Listener::Tcp(listener) => AsyncListener::Tcp(TcpListener::from_std(listener)?),
            Listener::Unix(listener, _) => AsyncListener::Unix(UnixListener::from_std(listener)?),
        })
    }

    async fn accept(&self) -> std::io::Result<(Conn, Peer)> {
        match self {
            AsyncListener::Tcp(listener) => {
                let (stream, remote) = listener.accept().await?;
                // Small responses must not wait on Nagle + delayed ACK.
                let _ = stream.set_nodelay(true);
                let local = stream
                    .local_addr()
                    .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
                Ok((Either::Left(stream), Peer { remote, local }))
            }
            AsyncListener::Unix(listener) => {
                let (stream, _) = listener.accept().await?;
                Ok((Either::Right(stream), UNIX_PEER))
            }
        }
    }
}

/// Its max_connections permit and, on an I/O shard, its count in the shard's load; an
/// upgraded connection keeps both after hyper lets go of it.
pub(crate) struct Held {
    _permit: tokio::sync::OwnedSemaphorePermit,
    pub(crate) shard_load: Option<Counted>,
}

impl Held {
    pub(crate) fn new(
        permit: tokio::sync::OwnedSemaphorePermit,
        shard_load: Option<Counted>,
    ) -> Self {
        Held {
            _permit: permit,
            shard_load,
        }
    }
}

/// The stream with what it holds, through hyper and past an upgrade: `prefix`, read off it before
/// hyper, is read first. A write its client takes nothing of for WRITE_TIMEOUT fails, so hyper
/// lets go of the connection and what it was writing.
pub(super) struct ConnIo<I> {
    io: I,
    _held: Held,
    prefix: Bytes,
    /// Armed while a write waits on the client; any progress disarms it.
    stall: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The last write waited: a flush done meanwhile is no progress (a TCP flush always is).
    write_waits: bool,
}

impl<I> ConnIo<I> {
    pub(super) fn new(io: I, held: Held, prefix: Bytes) -> Self {
        ConnIo {
            io,
            _held: held,
            prefix,
            stall: None,
            write_waits: false,
        }
    }

    /// `polled`, a write's poll (`write`) or a flush's or shutdown's, unless its client has taken
    /// nothing for WRITE_TIMEOUT: then a TimedOut error. Progress is a write done, or a flush done
    /// while no write waits (TLS sending what it buffered). Only a poll that waits arms the
    /// timer, so the common write costs nothing.
    fn unless_stalled<T>(
        &mut self,
        cx: &mut Context<'_>,
        write: bool,
        polled: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        if write {
            self.write_waits = polled.is_pending();
        }
        if polled.is_ready() {
            if !self.write_waits {
                self.stall = None;
            }
            return polled;
        }
        let stall = self
            .stall
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(super::WRITE_TIMEOUT)));
        if stall.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        self.stall = None;
        Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "the client took nothing for the write timeout",
        )))
    }

    /// Only a connection whose first bytes were read before hyper (handed back, or sniffed after
    /// a TLS handshake) has a prefix, read first; later reads pay one branch.
    #[cold]
    fn read_prefix(&mut self, buf: &mut tokio::io::ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let n = self.prefix.len().min(buf.remaining());
        buf.put_slice(&self.prefix.split_to(n));
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for ConnIo<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if !this.prefix.is_empty() {
            return this.read_prefix(buf);
        }
        Pin::new(&mut this.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for ConnIo<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_write(cx, buf);
        this.unless_stalled(cx, true, polled)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_write_vectored(cx, bufs);
        this.unless_stalled(cx, true, polled)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_flush(cx);
        this.unless_stalled(cx, false, polled)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_shutdown(cx);
        this.unless_stalled(cx, false, polled)
    }
}

/// The wait after an accept that failed for want of a resource.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(10);

/// A connection that failed on its own (aborted, reset, unreachable, or EPROTO, which Linux
/// reports from accept) or an interrupted call frees the next accept. Anything else (EMFILE,
/// ENFILE, out of memory) would fail again at once and spin a runtime thread: wait first.
async fn accept_failed(error: &std::io::Error) {
    use std::io::ErrorKind::{
        ConnectionAborted, ConnectionReset, HostUnreachable, Interrupted, NetworkDown,
        NetworkUnreachable,
    };
    let consumed = matches!(
        error.kind(),
        ConnectionAborted
            | ConnectionReset
            | Interrupted
            | NetworkDown
            | NetworkUnreachable
            | HostUnreachable
    ) || error.raw_os_error() == Some(libc::EPROTO);
    if !consumed {
        tokio::time::sleep(ACCEPT_BACKOFF).await;
    }
}

/// The next connection with its `conn_limit` permit; None once the drain began. The permit
/// comes first, so a flood waits in the kernel backlog instead of holding a task and a socket.
pub(crate) async fn next_accept(
    listener: &AsyncListener,
    conn_limit: &Arc<tokio::sync::Semaphore>,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Option<Accepted> {
    loop {
        let permit = tokio::select! {
            _ = shutdown_rx.changed() => return None,
            permit = conn_limit.clone().acquire_owned() => permit.ok()?, // closed
        };
        tokio::select! {
            _ = shutdown_rx.changed() => return None,
            accepted = listener.accept() => match accepted {
                Ok((conn, peer)) => {
                    let held = Held::new(permit, None);
                    return Some(Accepted { conn, peer, held });
                }
                Err(error) => {
                    drop(permit);
                    accept_failed(&error).await;
                }
            },
        }
    }
}

pub(super) async fn accept_loop(
    listener: AsyncListener,
    acceptor: Option<tokio_rustls::TlsAcceptor>,
    server: Arc<ServerInner>,
    max_connections: usize,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let conn_limit = Arc::new(tokio::sync::Semaphore::new(max_connections));
    while let Some(accepted) = next_accept(&listener, &conn_limit, &mut shutdown_rx).await {
        tokio::spawn(serve_conn(accepted, acceptor.clone(), server.clone()));
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Error, ErrorKind};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_failed_accept_waits_before_the_next_unless_only_its_connection_failed() {
        let waited = async |error: Error| {
            let started = tokio::time::Instant::now();
            accept_failed(&error).await;
            started.elapsed()
        };
        // EMFILE and ENFILE, the same numbers on Linux and macOS.
        for errno in [24, 23] {
            let out_of_descriptors = Error::from_raw_os_error(errno);
            assert!(
                waited(out_of_descriptors).await >= ACCEPT_BACKOFF,
                "errno {errno}"
            );
        }
        let consumed = [
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionReset,
            ErrorKind::Interrupted,
            ErrorKind::NetworkDown,
            ErrorKind::NetworkUnreachable,
            ErrorKind::HostUnreachable,
        ];
        for error in consumed
            .map(Error::from)
            .into_iter()
            .chain([Error::from_raw_os_error(libc::EPROTO)])
        {
            let what = format!("{error:?}");
            assert_eq!(
                waited(error).await,
                Duration::ZERO,
                "{what}: the next may go at once"
            );
        }
    }
}
