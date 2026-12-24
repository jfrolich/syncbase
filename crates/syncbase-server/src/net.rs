//! Accepted connections: how many there may be, and for how long a peer may
//! keep the server waiting.

use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// Since when a connection waits for a request. One timer watches it, rather than
/// one that every request arms anew.
pub struct Idle {
    start: Instant,
    /// Milliseconds after `start`, or [`BUSY`].
    since: AtomicU64,
}

const BUSY: u64 = u64::MAX;

impl Idle {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            since: AtomicU64::new(0),
        }
    }

    /// Run what answers a request.
    pub async fn answering<T>(&self, answer: impl Future<Output = T>) -> T {
        self.since.store(BUSY, Ordering::Relaxed);
        let answer = answer.await;
        self.touch();
        answer
    }

    fn touch(&self) {
        let now = self.start.elapsed().as_millis() as u64;
        self.since.store(now, Ordering::Relaxed);
    }

    /// Bytes of an answer went out, which may be that of the request before.
    fn wrote(&self) {
        if self.since.load(Ordering::Relaxed) != BUSY {
            self.touch();
        }
    }

    /// Wait until no request has come for as long as `patience`.
    pub async fn passed(&self, patience: Duration) {
        loop {
            let since = match self.since.load(Ordering::Relaxed) {
                BUSY => Instant::now(),
                ms => self.start + Duration::from_millis(ms),
            };
            if since.elapsed() >= patience {
                return;
            }
            tokio::time::sleep_until(since + patience).await;
        }
    }
}

/// A connection that fails a write once its peer takes nothing for a while,
/// and that counts among the open ones until it is dropped.
pub struct Conn<S> {
    stream: S,
    /// When the peer has taken too long; a socket whose peer reads needs none.
    stuck: Option<Pin<Box<Sleep>>>,
    patience: Duration,
    /// Told of what goes out: the next request is not due yet.
    idle: Arc<Idle>,
    _seat: Option<OwnedSemaphorePermit>,
}

impl<S> Conn<S> {
    fn new(stream: S, patience: Duration, seat: Option<OwnedSemaphorePermit>) -> Self {
        Self {
            stream,
            stuck: None,
            patience,
            idle: Arc::new(Idle::new()),
            _seat: seat,
        }
    }

    pub fn idle(&self) -> Arc<Idle> {
        self.idle.clone()
    }

    fn wrote<T>(&mut self, cx: &mut Context<'_>, p: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if p.is_ready() {
            self.stuck = None;
            self.idle.wrote();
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

    #[tokio::test]
    async fn a_connection_is_idle_from_its_last_answer() {
        let patience = Duration::from_millis(60);
        let (ours, _peer) = tokio::io::duplex(10);
        let mut conn = Conn::new(ours, patience, None);
        let idle = conn.idle();
        let start = Instant::now();
        let talk = async {
            // An answer may take longer than that, and so may its bytes.
            idle.answering(async {
                conn.write_all(&[1; 5]).await.unwrap();
                tokio::time::sleep(Duration::from_millis(150)).await;
            })
            .await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            conn.write_all(&[1; 5]).await.unwrap();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            _ = talk => {}
            _ = idle.passed(patience) => {}
        }
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(238), "{took:?}");
        assert!(took < Duration::from_millis(1000), "{took:?}");
    }
}
