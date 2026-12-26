//! Ends connections whose client stopped reading or sending, so that they
//! cannot hold files and memory forever.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Sleep;

/// Longer than the limits of single operations, which give better error messages.
const TIMEOUT: Duration = Duration::from_secs(120);

/// Runs while something makes no progress.
#[derive(Default)]
struct Timer(Option<Pin<Box<Sleep>>>);

impl Timer {
    fn watch<T>(&mut self, cx: &mut Context<'_>, poll: Poll<T>, stalled: impl FnOnce() -> T) -> Poll<T> {
        if poll.is_ready() {
            self.0 = None;
            return poll;
        }
        let sleep = self.0.get_or_insert_with(|| Box::pin(tokio::time::sleep(TIMEOUT)));
        sleep.as_mut().poll(cx).map(|()| stalled())
    }
}

/// A connection on which writes fail once the client stops reading.
/// Waiting to read is normal: the client may be waiting for a reply.
pub struct Connection {
    stream: TcpStream,
    timer: Timer,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream, timer: Timer::default() }
    }
}

fn not_reading() -> io::Result<usize> {
    Err(io::Error::new(io::ErrorKind::TimedOut, "the client stopped reading"))
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.timer.watch(cx, poll, not_reading)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.timer.watch(cx, poll, not_reading)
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

/// A request body that fails once the client stops sending.
pub struct RequestBody {
    body: Body,
    timer: Timer,
}

impl RequestBody {
    pub fn new(body: Body) -> Self {
        Self { body, timer: Timer::default() }
    }
}

impl HttpBody for RequestBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, axum::Error>>> {
        let poll = Pin::new(&mut self.body).poll_frame(cx);
        self.timer.watch(cx, poll, || {
            let e = io::Error::new(io::ErrorKind::TimedOut, "the client stopped sending");
            Some(Err(axum::Error::new(e)))
        })
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_reading_is_disconnected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let mut connection = Connection::new(listener.accept().await.unwrap().0);
        // More than any socket buffer holds.
        let error = connection.write_all(&vec![0; 64 << 20]).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_sending_ends_the_body() {
        let endless = Body::from_stream(futures::stream::pending::<io::Result<Bytes>>());
        assert!(axum::body::to_bytes(Body::new(RequestBody::new(endless)), 10).await.is_err());
    }
}
