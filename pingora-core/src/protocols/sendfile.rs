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

//! Zero-copy file-to-socket transfer (`sendfile(2)`).
//!
//! A stream that can move bytes from a file descriptor to the peer without copying them
//! through user space implements [`SendFile`]. Pingora's own plain TCP and Unix streams
//! ([`l4::stream::Stream`](super::l4::stream::Stream)) do so natively on Linux.
//!
//! Streams defined outside of Pingora (for example a kernel TLS stream that wraps
//! `SSL_sendfile`) are reached through `Box<dyn IO>`, which can only be inspected through
//! [`IO::as_any`](super::IO::as_any). Such crates register a [`SendFileAdapter`] with
//! [`register_adapter`] that downcasts to their type. This keeps the [`IO`](super::IO)
//! trait unchanged.

use std::any::Any;
use std::io;
#[cfg(unix)]
use std::os::unix::io::RawFd;
#[cfg(not(unix))]
pub type RawFd = i32;
use std::sync::RwLock;
use std::task::{Context, Poll};

/// A stream that can send part of a file to its peer without a user space copy.
pub trait SendFile: Send + Sync {
    /// Send up to `len` bytes of `file` starting at `offset`. Returns the number of bytes
    /// sent; `Ok(0)` with `len > 0` means the peer is gone.
    ///
    /// The caller must have flushed every byte it buffered on this stream before.
    fn poll_sendfile(
        &self,
        cx: &mut Context<'_>,
        file: RawFd,
        offset: u64,
        len: usize,
    ) -> Poll<io::Result<usize>>;

    /// Send `buf` as the start of a message that file data will follow (for example an
    /// HTTP response header), letting the transport coalesce them (`MSG_MORE`).
    ///
    /// The default reports [`io::ErrorKind::Unsupported`]; the caller then writes `buf`
    /// through the stream's regular `AsyncWrite` path and flushes it.
    fn poll_send_prefix(&self, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(Err(io::ErrorKind::Unsupported.into()))
    }
}

/// Maps a concrete stream (seen through [`IO::as_any`](super::IO::as_any)) to its
/// [`SendFile`] implementation, or `None` if the adapter does not know the type or the
/// stream cannot use sendfile right now (e.g. kernel TLS is off for this connection).
pub type SendFileAdapter = fn(&dyn Any) -> Option<&dyn SendFile>;

static ADAPTERS: RwLock<Vec<SendFileAdapter>> = RwLock::new(Vec::new());

/// Register an adapter for a stream type defined outside of Pingora. Adapters are tried
/// in registration order after Pingora's own streams.
pub fn register_adapter(adapter: SendFileAdapter) {
    let mut a = ADAPTERS.write().unwrap_or_else(|e| e.into_inner());
    if !a.iter().any(|f| std::ptr::fn_addr_eq(*f, adapter)) {
        a.push(adapter);
    }
}

/// Find the [`SendFile`] implementation of a stream, if any.
pub fn as_sendfile(stream: &dyn Any) -> Option<&dyn SendFile> {
    if let Some(s) = stream.downcast_ref::<super::l4::stream::Stream>() {
        return s.sendfile_capable().then_some(s as &dyn SendFile);
    }
    let adapters = ADAPTERS.read().unwrap_or_else(|e| e.into_inner());
    adapters.iter().find_map(|f| f(stream))
}

/// `sendfile(2)` on a non-blocking socket. Returns `WouldBlock` when the socket is full.
#[cfg(target_os = "linux")]
pub fn sendfile_raw(sock: RawFd, file: RawFd, offset: u64, len: usize) -> io::Result<usize> {
    let mut off = offset as libc::off_t;
    // A single call moves at most 0x7ffff000 bytes on Linux.
    let len = len.min(0x7fff_f000);
    // SAFETY: plain syscall on caller-provided descriptors; `off` is a valid pointer.
    let n = unsafe { libc::sendfile(sock, file, &mut off, len) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// `send(2)` with `MSG_MORE` so the kernel holds a short prefix until the file data that
/// follows it is queued, instead of sending it in a packet of its own.
#[cfg(target_os = "linux")]
pub fn send_more_raw(sock: RawFd, buf: &[u8]) -> io::Result<usize> {
    // SAFETY: `buf` is valid for `buf.len()` bytes.
    let n = unsafe {
        libc::send(
            sock,
            buf.as_ptr() as *const libc::c_void,
            buf.len(),
            libc::MSG_MORE | libc::MSG_NOSIGNAL,
        )
    };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::io::AsRawFd;

    struct Fake;
    impl SendFile for Fake {
        fn poll_sendfile(
            &self,
            _cx: &mut Context<'_>,
            _file: RawFd,
            _offset: u64,
            len: usize,
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(len))
        }
    }
    static FAKE: Fake = Fake;
    struct Marker;

    fn adapter(s: &dyn Any) -> Option<&dyn SendFile> {
        s.is::<Marker>().then_some(&FAKE as &dyn SendFile)
    }

    #[test]
    fn adapters_are_consulted() {
        assert!(as_sendfile(&5u32).is_none());
        register_adapter(adapter);
        register_adapter(adapter);
        assert_eq!(ADAPTERS.read().unwrap().len(), 1);
        assert!(as_sendfile(&Marker).is_some());
    }

    #[test]
    fn raw_sendfile_to_socketpair() {
        let path = std::env::temp_dir().join(format!("pingora-sendfile-{}", std::process::id()));
        let mut f = std::fs::File::options()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        f.write_all(b"hello sendfile").unwrap();
        let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
        let n = sendfile_raw(a.as_raw_fd(), f.as_raw_fd(), 6, 8).unwrap();
        assert_eq!(n, 8);
        let mut buf = [0u8; 8];
        use std::io::Read;
        (&b).read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"sendfile");
    }
}
