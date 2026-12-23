// Copyright 2026 Cloudflare, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Write coalescing for downstream HTTP/2 connections
//!
//! The `h2` crate flushes its transport after every DATA frame that it does not copy into
//! its own buffer. Over TLS each such frame then costs two records and two `send` calls
//! (the frame head with the first bytes of the payload, and the rest), and responses that
//! are ready at the same time are never sent together.
//!
//! [`Corked`] collects what `h2` writes and leaves out these flushes. The task that drives
//! the connection sends the collected bytes when the connection has nothing more to do
//! ([`Uncork::flush_when_idle`]), so nothing waits longer than the current poll.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Bytes collected before they are written out without waiting for the end of the poll:
/// four full TLS records.
const CORK_SIZE: usize = 64 * 1024;
/// An empty buffer larger than this is freed, so idle connections do not hold one.
const KEEP_SIZE: usize = 4 * 1024;

struct Inner<S> {
    io: S,
    buf: Vec<u8>,
    /// How much of `buf` was written.
    sent: usize,
}

impl<S: AsyncWrite + Unpin> Inner<S> {
    /// Write out the collected bytes, without flushing `io`.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.sent < self.buf.len() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.buf[self.sent..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.sent += n;
        }
        self.sent = 0;
        if self.buf.capacity() > KEEP_SIZE {
            self.buf = Vec::new();
        } else {
            self.buf.clear();
        }
        Poll::Ready(Ok(()))
    }

    /// Wait for room in the buffer and return how much there is.
    fn poll_room(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        if self.buf.len() >= CORK_SIZE {
            ready!(self.poll_drain(cx))?;
        }
        Poll::Ready(Ok(CORK_SIZE - self.buf.len()))
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
        Pin::new(&mut self.io).poll_flush(cx)
    }
}

/// The transport handed to `h2`.
pub(crate) struct Corked<S>(Arc<Mutex<Inner<S>>>);

/// Sends what the matching [`Corked`] collected.
pub(crate) struct Uncork<S>(Arc<Mutex<Inner<S>>>);

/// Split `io` into the transport for `h2` and the handle that flushes it.
pub(crate) fn cork<S>(io: S) -> (Corked<S>, Uncork<S>) {
    let inner = Arc::new(Mutex::new(Inner {
        io,
        buf: Vec::new(),
        sent: 0,
    }));
    (Corked(inner.clone()), Uncork(inner))
}

impl<S: AsyncWrite + Unpin> Uncork<S> {
    /// Run `fut`, which drives the `h2` connection, and flush each time it has to wait.
    ///
    /// Write errors are left to `fut`: `h2` sees them on its next read or write. This is
    /// as cancel-safe as `fut`.
    pub(crate) async fn flush_when_idle<F: Future>(&self, fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| {
            let r = fut.as_mut().poll(cx);
            if r.is_pending() {
                let _ = self.0.lock().poll_flush(cx);
            }
            r
        })
        .await
    }

    /// Send what is left when the connection is over, as far as the socket takes it now.
    pub(crate) async fn finish(&self) {
        std::future::poll_fn(|cx| {
            let _ = self.0.lock().poll_flush(cx);
            Poll::Ready(())
        })
        .await
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Corked<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.lock().io).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Corked<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut inner = self.0.lock();
        let n = ready!(inner.poll_room(cx))?.min(data.len());
        inner.buf.extend_from_slice(&data[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut inner = self.0.lock();
        let room = ready!(inner.poll_room(cx))?;
        let mut left = room;
        for b in bufs {
            let n = left.min(b.len());
            inner.buf.extend_from_slice(&b[..n]);
            left -= n;
        }
        Poll::Ready(Ok(room - left))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    /// Does nothing: see [`Uncork::flush_when_idle`].
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut inner = self.0.lock();
        ready!(inner.poll_flush(cx))?;
        Pin::new(&mut inner.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn collects_until_idle() {
        let (a, mut b) = tokio::io::duplex(1024 * 1024);
        let (mut io, uncork) = cork(a);
        io.write_all(b"one ").await.unwrap();
        io.flush().await.unwrap();
        io.write_all(b"two").await.unwrap();
        let mut got = [0u8; 7];
        let early = tokio::time::timeout(std::time::Duration::from_millis(20), b.read(&mut got));
        assert!(early.await.is_err(), "nothing is sent before the flush");

        // The driving future waits for the peer, which waits for our bytes.
        let peer = tokio::spawn(async move {
            b.read_exact(&mut got).await.unwrap();
            b.write_all(b"!").await.unwrap();
            (got, b)
        });
        let read = uncork.flush_when_idle(io.read_u8()).await.unwrap();
        assert_eq!(read, b'!');
        assert_eq!(&peer.await.unwrap().0, b"one two");
    }

    #[tokio::test]
    async fn large_writes_go_through_a_slow_transport() {
        let (a, mut b) = tokio::io::duplex(1000);
        let (mut io, uncork) = cork(a);
        let data: Vec<u8> = (0..300_000u32).map(|i| i as u8).collect();
        let want = data.clone();
        let peer = tokio::spawn(async move {
            let mut got = Vec::new();
            b.read_to_end(&mut got).await.unwrap();
            got
        });
        uncork
            .flush_when_idle(async {
                let (x, y) = data.split_at(100_000);
                io.write_all(x).await.unwrap();
                let mut rest = bytes::Buf::chain(&y[..5], &y[5..]);
                io.write_all_buf(&mut rest).await.unwrap();
                io.shutdown().await.unwrap();
            })
            .await;
        drop((io, uncork));
        assert!(peer.await.unwrap() == want);
    }
}
