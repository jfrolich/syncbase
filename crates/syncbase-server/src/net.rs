//! Accepted connections: how many there may be, and for how long a peer may
//! keep the server waiting.

use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};

/// Connections open at once, WebSockets among them; more are closed at once.
const MAX_CONNECTIONS: usize = 10_000;
/// A peer that takes none of its bytes for this long is gone.
const WRITE_PATIENCE: Duration = Duration::from_secs(60);

/// A connection that fails a write once its peer takes nothing for a while,
/// and that counts among the open ones until it is dropped.
pub struct Conn<S> {
    stream: S,
    /// When the peer has taken too long; a socket whose peer reads needs none.
    stuck: Option<Pin<Box<Sleep>>>,
    patience: Duration,
    _seat: Option<OwnedSemaphorePermit>,
}

impl<S> Conn<S> {
    fn new(stream: S, patience: Duration, seat: Option<OwnedSemaphorePermit>) -> Self {
        Self {
            stream,
            stuck: None,
            patience,
            _seat: seat,
        }
    }

    fn wrote<T>(&mut self, cx: &mut Context<'_>, p: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if p.is_ready() {
            self.stuck = None;
            return p;
        }
        let patience = self.patience;
        let stuck = self
            .stuck
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(Instant::now() + patience)));
        ready!(stuck.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Conn<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Conn<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let p = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.wrote(cx, p)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let p = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.wrote(cx, p)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// The connections of a listener.
pub struct Door {
    listener: TcpListener,
    seats: Arc<Semaphore>,
}

impl Door {
    pub fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            seats: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        }
    }

    pub async fn next(&self) -> Conn<TcpStream> {
        loop {
            let Ok((stream, _)) = self.listener.accept().await else {
                // The peer is gone already, or the process has no file left for
                // it: the next one may do better once others have closed.
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            if let Ok(seat) = self.seats.clone().try_acquire_owned() {
                let _ = stream.set_nodelay(true);
                return Conn::new(stream, WRITE_PATIENCE, Some(seat));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_peer_that_takes_nothing_is_given_up_and_a_slow_one_is_not() {
        let (ours, mut peer) = tokio::io::duplex(10);
        let mut conn = Conn::new(ours, Duration::from_millis(50), None);
        let reader = tokio::spawn(async move {
            let mut got = [0; 10];
            for _ in 0..6 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                peer.read_exact(&mut got).await.unwrap();
            }
            peer
        });
        // 60 bytes, taken over 120 ms, and 10 more that fit.
        conn.write_all(&[1; 70]).await.unwrap();
        let _peer = reader.await.unwrap();
        let e = conn.write_all(&[1; 10]).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut);
    }
}
