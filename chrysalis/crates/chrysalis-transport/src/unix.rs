/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A Chrysalis carrier that sends datagrams through filesystem-named Unix
//! sockets.
//!
//! Alice and Bob use the same filesystem view. Bob binds `/tmp/bob.sock`
//! with [`UnixDatagramSocket::bind`] and hands Alice `unix:///tmp/bob.sock`.
//! Alice parses it as a [`UnixDatagramAddr`] and converts it to a
//! [`DatagramAddr`] for her send.
//!
//! ```text
//! Bob binds            /tmp/bob.sock
//! Text Bob hands Alice unix:///tmp/bob.sock
//!
//! Alice's DatagramAddr:
//!   scheme             unixgram
//!   bytes              2f 74 6d 70 2f 62 6f 62 2e 73 6f 63 6b
//!                      /  t  m  p  /  b  o  b  .  s  o  c  k
//! ```
//!
//! Alice's socket reads the path bytes and passes the path to the kernel.
//! When Bob receives a datagram from Alice's named socket, he gets her
//! source path, as she bound it, in the same format. If she bound an absolute
//! path, he can pass that address to [`DatagramSocket::try_send_to`] to reply.
//!
//! ## Unix datagram address invariants
//!
//! - **UNA-1 (socket-path).** A [`UnixSocketPath`] starts at the filesystem
//!   root, contains valid UTF-8 and no NUL, and leaves room for the terminating
//!   NUL in `sun_path`. Its constructors report the first failed check in
//!   this order: empty, relative, non-UTF-8, NUL, then too long.
//! - **UNA-2 (one-spelling).** [`UnixDatagramAddr::PREFIX`] defines `unix://`
//!   for the endpoint parser, formatter, and Unix datagram diagnostic output.
//! - **UNA-3 (text-round-trip).** Formatting an endpoint and parsing it back
//!   keeps the path bytes. `/tmp//a.sock` and `/tmp/a.sock` are distinct address
//!   values even when they resolve to the same socket.
//! - **UNA-4 (binary-encoding).** A typed endpoint, a socket's own address, and
//!   a named source all use the `unixgram` scheme and the path's bytes. The
//!   socket reads that same layout for a send.

use std::ffi::OsStr;
use std::io;
use std::io::IoSliceMut;
use std::mem;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::io::AsRawFd as _;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use tokio::io::Interest;
use tokio::io::ReadBuf;
use tokio::net::UnixDatagram;

use crate::DatagramAddr;
use crate::DatagramRecvMeta;
use crate::DatagramSocket;
use crate::DatagramTransmit;
use crate::datagram::DATAGRAM_BATCH_SIZE;
use crate::shutdown::ShutdownState;

/// A filesystem path a Unix socket address can carry.
///
/// An absolute path keeps the caller's working directory out of the lookup.
/// Peers still need a shared filesystem view. The type stores the exact path
/// spelling, and equality and hashing use that spelling.
#[derive(Clone, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub struct UnixSocketPath(String);

impl UnixSocketPath {
    /// Returns the path.
    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl TryFrom<&Path> for UnixSocketPath {
    /// The rejected path and the first check it failed.
    type Error = UnixSocketPathError;

    /// Checks a filesystem path for use as a Unix socket address (UNA-1).
    ///
    /// # Errors
    ///
    /// Checks, in order, that the path is nonempty, absolute, UTF-8, free of
    /// NUL bytes and shorter than `sun_path`, and returns the matching
    /// [`UnixSocketPathError`] for the first that fails.
    fn try_from(path: &Path) -> Result<Self, Self::Error> {
        // UNA-1: one check for every constructor, in the documented order.
        if path.as_os_str().is_empty() {
            return Err(UnixSocketPathError::Empty);
        }
        if !path.is_absolute() {
            return Err(UnixSocketPathError::Relative(path.to_owned()));
        }
        let text = path
            .to_str()
            .ok_or_else(|| UnixSocketPathError::NotUtf8(path.to_owned()))?;
        if text.contains('\0') {
            return Err(UnixSocketPathError::ContainsNul(text.to_owned()));
        }
        if text.len() >= SUN_PATH_CAPACITY {
            return Err(UnixSocketPathError::TooLong(text.to_owned()));
        }
        Ok(Self(text.to_owned()))
    }
}

impl TryFrom<String> for UnixSocketPath {
    /// The rejected path and the first check it failed.
    type Error = UnixSocketPathError;

    /// Checks a pathname supplied as a `String` (UNA-1).
    ///
    /// # Errors
    ///
    /// Uses the checks from `TryFrom<&Path>`. The string already supplies
    /// valid UTF-8.
    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::try_from(Path::new(&text))
    }
}

impl FromStr for UnixSocketPath {
    /// The rejected path and the first check it failed.
    type Err = UnixSocketPathError;

    /// Parses a Unix socket path from text (UNA-1).
    ///
    /// # Errors
    ///
    /// Uses the checks from `TryFrom<&Path>`. The input text already supplies
    /// valid UTF-8.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_from(Path::new(text))
    }
}

/// Why a path is not a [`UnixSocketPath`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum UnixSocketPathError {
    /// The path is empty.
    #[error("Unix socket path is empty")]
    Empty,
    /// The path is relative, so its meaning depends on the caller's working
    /// directory.
    #[error("Unix socket path {} is relative", .0.display())]
    Relative(PathBuf),
    /// The path has bytes that cannot be preserved in UTF-8 endpoint text.
    #[error("Unix socket path {} is not UTF-8", .0.display())]
    NotUtf8(PathBuf),
    /// The path contains a NUL byte, which a socket address cannot carry.
    #[error("Unix socket path {0:?} contains a NUL byte")]
    ContainsNul(String),
    /// The path leaves no room for a terminating NUL in `sun_path`.
    #[error("Unix socket path {0} is too long for a socket address")]
    TooLong(String),
}

/// The address of a Unix datagram peer.
///
/// Write `unix://` followed by the absolute path. For example,
/// `unix:///tmp/bob.sock` names `/tmp/bob.sock`. The CLI uses `unix://*`
/// to ask for a local socket path.
#[derive(
    Clone,
    Debug,
    Eq,
    PartialEq,
    Hash,
    derive_more::Display,
    derive_more::From
)]
#[display("{}{_0}", Self::PREFIX)]
pub struct UnixDatagramAddr(UnixSocketPath);

impl UnixDatagramAddr {
    /// The prefix of a Unix datagram endpoint's text form (UNA-2).
    pub const PREFIX: &str = "unix://";

    /// Returns the endpoint's socket path.
    pub fn socket_path(&self) -> &UnixSocketPath {
        &self.0
    }
}

impl FromStr for UnixDatagramAddr {
    /// The rejected text and why it is not a Unix datagram endpoint.
    type Err = ParseUnixDatagramAddrError;

    /// Parses a Unix datagram endpoint such as `unix:///tmp/chrysalis.sock`
    /// (UNA-1, UNA-2).
    ///
    /// # Errors
    ///
    /// Returns [`ParseUnixDatagramAddrError::MissingPrefix`] if the text does
    /// not start with `unix://`. If the rest is not a [`UnixSocketPath`],
    /// [`ParseUnixDatagramAddrError::Rejected`] carries the path's error.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let path = text.strip_prefix(Self::PREFIX).ok_or_else(|| {
            ParseUnixDatagramAddrError::MissingPrefix {
                text: text.to_owned(),
            }
        })?;
        UnixSocketPath::from_str(path).map(Self).map_err(|source| {
            ParseUnixDatagramAddrError::Rejected {
                text: text.to_owned(),
                source,
            }
        })
    }
}

/// Encodes the endpoint in the `unixgram` scheme (UNA-4).
impl From<UnixDatagramAddr> for DatagramAddr {
    fn from(address: UnixDatagramAddr) -> Self {
        unix_addr(address.0.as_path())
    }
}

/// Why text is not a [`UnixDatagramAddr`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ParseUnixDatagramAddrError {
    /// The text does not start with [`UnixDatagramAddr::PREFIX`].
    #[error("Unix datagram endpoint {text:?} does not start with {prefix}", prefix = UnixDatagramAddr::PREFIX)]
    MissingPrefix {
        /// The rejected text.
        text: String,
    },
    /// The path after the prefix is not a [`UnixSocketPath`].
    #[error("Unix datagram endpoint {text:?} is not a peer endpoint")]
    Rejected {
        /// The rejected text.
        text: String,
        /// Which check the path failed.
        #[source]
        source: UnixSocketPathError,
    },
}

/// A filesystem-named Unix datagram binding.
#[derive(Debug)]
pub struct UnixDatagramSocket {
    socket: UnixDatagram,
    path: PathBuf,
    datagram_addr: DatagramAddr,
    shutdown_state: ShutdownState,
}

impl UnixDatagramSocket {
    /// Binds a Unix datagram socket at `path`.
    ///
    /// This takes an OS path. To share it as endpoint text, first validate
    /// it as a [`UnixSocketPath`] and format it through [`UnixDatagramAddr`].
    ///
    /// The caller owns removal of the socket path after this binding is dropped.
    pub fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_owned();
        let socket = UnixDatagram::bind(&path)?;
        Ok(Self {
            socket,
            datagram_addr: unix_addr(&path),
            path,
            shutdown_state: ShutdownState::default(),
        })
    }

    /// Idempotently requests transport shutdown.
    pub fn shutdown(&self) {
        if self.shutdown_state.shutdown() {
            self.shutdown_state.terminate();
        }
    }

    /// Waits until transport shutdown has completed.
    pub async fn join(&self) {
        self.shutdown_state.join().await;
    }

    /// Returns the bound filesystem path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl DatagramSocket for UnixDatagramSocket {
    fn shutdown(&self) {
        UnixDatagramSocket::shutdown(self);
    }

    fn join(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(UnixDatagramSocket::join(self))
    }

    fn local_addr(&self) -> &DatagramAddr {
        &self.datagram_addr
    }

    fn try_send_to(&self, datagram: &[u8], destination: &DatagramAddr) -> io::Result<()> {
        if !self.shutdown_state.is_running() {
            return Err(shutdown_error("Unix datagram transport is shut down"));
        }
        let destination = decode_unix_addr(destination)?;
        match self.socket.try_send_to(datagram, destination) {
            Ok(sent) if sent == datagram.len() => Ok(()),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "partial Unix datagram send",
            )),
            Err(error) => Err(error),
        }
    }

    fn try_send_transmit(&self, transmit: &DatagramTransmit<'_>) -> io::Result<usize> {
        if !self.shutdown_state.is_running() {
            return Err(shutdown_error("Unix datagram transport is shut down"));
        }
        let destination = decode_unix_addr(transmit.destination)?;
        let segment_size = transmit.segment_size.unwrap_or(transmit.contents.len());
        if segment_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix datagram segment size must be nonzero",
            ));
        }
        match self.socket.try_io(Interest::WRITABLE, || {
            send_mmsg(&self.socket, transmit.contents, segment_size, destination)
        }) {
            Ok(sent) => Ok(sent),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(0),
            Err(error) => Err(error),
        }
    }

    fn poll_send_ready(
        &self,
        cx: &mut Context<'_>,
        _transmit: &DatagramTransmit<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("Unix datagram transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("Unix datagram transport is shut down")));
        }
        self.socket.poll_send_ready(cx)
    }

    fn poll_recv_from(
        &self,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<DatagramAddr>> {
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("Unix datagram transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("Unix datagram transport is shut down")));
        }
        match self.socket.poll_recv_from(cx, buffer) {
            Poll::Ready(Ok(source)) => {
                let Some(path) = source.as_pathname() else {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::AddrNotAvailable,
                        "Unix datagram source has no filesystem path",
                    )));
                };
                Poll::Ready(Ok(unix_addr(path)))
            }
            Poll::Ready(Err(error)) => {
                self.shutdown();
                Poll::Ready(Err(error))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        buffers: &mut [IoSliceMut<'_>],
        meta: &mut [DatagramRecvMeta],
    ) -> Poll<io::Result<usize>> {
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("Unix datagram transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        let capacity = buffers.len().min(meta.len()).min(DATAGRAM_BATCH_SIZE);
        if capacity == 0 {
            return Poll::Ready(Ok(0));
        }
        loop {
            ready!(self.socket.poll_recv_ready(cx))?;
            match self.socket.try_io(Interest::READABLE, || {
                recv_mmsg(&self.socket, &mut buffers[..capacity])
            }) {
                Ok(received) => {
                    let count = received.len();
                    for (output, (len, source)) in meta[..count].iter_mut().zip(received) {
                        *output = DatagramRecvMeta {
                            source: unix_addr(&source),
                            len,
                            stride: len,
                            ecn: None,
                            destination_ip: None,
                        };
                    }
                    return Poll::Ready(Ok(count));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }

    fn max_transmit_segments(&self) -> usize {
        DATAGRAM_BATCH_SIZE
    }

    fn may_fragment(&self) -> bool {
        false
    }
}

fn unix_addr(path: &Path) -> DatagramAddr {
    DatagramAddr::new("unixgram", path.as_os_str().as_bytes().to_vec())
}

/// Extracts an OS path from `unixgram` bytes.
///
/// The send path also accepts addresses returned by receive. This step checks
/// the scheme and preserves the path bytes. On `try_send_transmit`,
/// `encode_sockaddr` checks for NUL bytes and length before the path goes to
/// the kernel; `try_send_to` hands the path to Tokio's
/// `UnixDatagram::try_send_to`, which builds its own socket address.
fn decode_unix_addr(address: &DatagramAddr) -> io::Result<&Path> {
    if address.scheme() != "unixgram" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Unix datagram address",
        ));
    }
    Ok(Path::new(OsStr::from_bytes(address.opaque())))
}

fn send_mmsg(
    socket: &UnixDatagram,
    contents: &[u8],
    segment_size: usize,
    destination: &Path,
) -> io::Result<usize> {
    let (address, address_len) = encode_sockaddr(destination)?;
    // SAFETY: Zero is a valid empty iovec; every active entry is initialized below.
    let mut iovecs: [libc::iovec; DATAGRAM_BATCH_SIZE] = unsafe { mem::zeroed() };
    // SAFETY: Zero is a valid empty mmsghdr; every active entry is initialized below.
    let mut messages: [libc::mmsghdr; DATAGRAM_BATCH_SIZE] = unsafe { mem::zeroed() };
    let mut count = 0;
    for (index, datagram) in contents
        .chunks(segment_size)
        .take(DATAGRAM_BATCH_SIZE)
        .enumerate()
    {
        iovecs[index].iov_base = datagram.as_ptr().cast_mut().cast();
        iovecs[index].iov_len = datagram.len();
        messages[index].msg_hdr.msg_name = (&address as *const libc::sockaddr_un).cast_mut().cast();
        messages[index].msg_hdr.msg_namelen = address_len;
        messages[index].msg_hdr.msg_iov = &mut iovecs[index];
        messages[index].msg_hdr.msg_iovlen = 1;
        count += 1;
    }
    loop {
        // SAFETY: Every active message references live address, iovec, and payload storage.
        let sent = unsafe {
            libc::sendmmsg(
                socket.as_raw_fd(),
                messages.as_mut_ptr(),
                count as libc::c_uint,
                libc::MSG_DONTWAIT,
            )
        };
        if sent >= 0 {
            return Ok(sent as usize);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// The size of `sockaddr_un`'s `sun_path`, which holds a path and its
/// terminating NUL: the bytes after `sun_path`'s offset, since it is the
/// struct's last field.
const SUN_PATH_CAPACITY: usize =
    mem::size_of::<libc::sockaddr_un>() - mem::offset_of!(libc::sockaddr_un, sun_path);

fn encode_sockaddr(path: &Path) -> io::Result<(libc::sockaddr_un, libc::socklen_t)> {
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: Zero initializes the unused path suffix and trailing terminator.
    let mut address: libc::sockaddr_un = unsafe { mem::zeroed() };
    if bytes.contains(&0) || bytes.len() >= address.sun_path.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Unix datagram path",
        ));
    }
    address.sun_family = libc::AF_UNIX as libc::sa_family_t;
    // SAFETY: The length check bounds the copy within sun_path, and both buffers are live.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            address.sun_path.as_mut_ptr().cast(),
            bytes.len(),
        );
    }
    let len = mem::offset_of!(libc::sockaddr_un, sun_path) + bytes.len() + 1;
    Ok((address, len as libc::socklen_t))
}

fn recv_mmsg(
    socket: &UnixDatagram,
    buffers: &mut [IoSliceMut<'_>],
) -> io::Result<Vec<(usize, PathBuf)>> {
    let count = buffers.len().min(DATAGRAM_BATCH_SIZE);
    // SAFETY: Zero is a valid inert representation for sockaddr_un before recvmmsg fills it.
    let mut addresses: [libc::sockaddr_un; DATAGRAM_BATCH_SIZE] = unsafe { mem::zeroed() };
    // SAFETY: Zero is a valid empty mmsghdr; every field consumed below is initialized before use.
    let mut messages: [libc::mmsghdr; DATAGRAM_BATCH_SIZE] = unsafe { mem::zeroed() };
    for index in 0..count {
        messages[index].msg_hdr.msg_name = (&mut addresses[index] as *mut libc::sockaddr_un).cast();
        messages[index].msg_hdr.msg_namelen = mem::size_of::<libc::sockaddr_un>() as _;
        messages[index].msg_hdr.msg_iov = (&mut buffers[index] as *mut IoSliceMut<'_>).cast();
        messages[index].msg_hdr.msg_iovlen = 1;
    }
    let received = loop {
        // SAFETY: Every active message references live address and buffer storage for this call.
        let received = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                messages.as_mut_ptr(),
                count as libc::c_uint,
                libc::MSG_DONTWAIT,
                std::ptr::null_mut(),
            )
        };
        if received >= 0 {
            break received as usize;
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    };
    (0..received)
        .map(|index| {
            Ok((
                messages[index].msg_len as usize,
                decode_sockaddr(&addresses[index], messages[index].msg_hdr.msg_namelen)?,
            ))
        })
        .collect()
}

fn decode_sockaddr(address: &libc::sockaddr_un, len: libc::socklen_t) -> io::Result<PathBuf> {
    if address.sun_family != libc::AF_UNIX as libc::sa_family_t {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "received non-Unix datagram address",
        ));
    }
    let offset = mem::offset_of!(libc::sockaddr_un, sun_path);
    let len = usize::try_from(len)
        .unwrap_or_default()
        .saturating_sub(offset)
        .min(address.sun_path.len());
    // SAFETY: `len` is bounded by sun_path, whose bytes remain live for the returned slice use.
    let bytes = unsafe { std::slice::from_raw_parts(address.sun_path.as_ptr().cast(), len) };
    let bytes = bytes.strip_suffix(&[0]).unwrap_or(bytes);
    Ok(Path::new(OsStr::from_bytes(bytes)).to_owned())
}

fn shutdown_error(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, message)
}

impl Drop for UnixDatagramSocket {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    // ── Unix datagram address invariant coverage ──
    // UNA-1: unix_socket_path_rejects_each_invalid_path_in_order,
    //        unix_socket_path_accepts_the_longest_path_sun_path_holds,
    //        sun_path_capacity_is_the_field_length,
    //        unix_datagram_addr_rejects_the_bind_wildcard
    // UNA-2: unix_datagram_addr_text_round_trips,
    //        unix_datagram_addr_requires_its_prefix; outside tests,
    //        `"unix://"` appears in this crate only in `PREFIX`
    // UNA-3: unix_datagram_addr_text_round_trips,
    //        unix_socket_path_compares_bytes
    // UNA-4: unix_datagram_addr_encodes_golden_bytes,
    //        unix_datagram_addr_reaches_a_bound_socket; own-address side:
    //        structural, both use `unix_addr`;
    //        round_trip_preserves_boundaries_and_source_addresses checks
    //        received sources against `local_addr`

    static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

    fn unix_datagram_addr(text: &str) -> crate::UnixDatagramAddr {
        text.parse().expect("parse Unix datagram endpoint")
    }

    // UNA-1: each rejection on its own input, and the first failing check
    // wins.
    #[test]
    fn unix_socket_path_rejects_each_invalid_path_in_order() {
        use crate::UnixSocketPathError;

        let too_long = format!("/{}", "a".repeat(SUN_PATH_CAPACITY - 1));
        let cases = [
            (PathBuf::new(), UnixSocketPathError::Empty),
            (
                PathBuf::from("relative.sock"),
                UnixSocketPathError::Relative(PathBuf::from("relative.sock")),
            ),
            (
                PathBuf::from("relative\0.sock"),
                UnixSocketPathError::Relative(PathBuf::from("relative\0.sock")),
            ),
            (
                PathBuf::from(OsStr::from_bytes(b"/tmp/\xff.sock")),
                UnixSocketPathError::NotUtf8(PathBuf::from(OsStr::from_bytes(b"/tmp/\xff.sock"))),
            ),
            (
                PathBuf::from("/tmp/a\0b.sock"),
                UnixSocketPathError::ContainsNul("/tmp/a\0b.sock".to_owned()),
            ),
            (
                PathBuf::from(&too_long),
                UnixSocketPathError::TooLong(too_long.clone()),
            ),
        ];
        for (path, expected) in cases {
            let error = crate::UnixSocketPath::try_from(path.as_path())
                .expect_err("an invalid socket path is rejected");
            assert_eq!(error, expected, "{}", path.display());
            if let Some(text) = path.to_str() {
                assert_eq!(text.parse::<crate::UnixSocketPath>(), Err(expected.clone()));
                assert_eq!(
                    crate::UnixSocketPath::try_from(text.to_owned()),
                    Err(expected)
                );
            }
        }
    }

    // UNA-1: the constant the type checks against is `sun_path`'s length,
    // which `encode_sockaddr` bounds its copy by.
    #[test]
    fn sun_path_capacity_is_the_field_length() {
        let (address, _) = encode_sockaddr(Path::new("/")).expect("encode the root path");
        assert_eq!(SUN_PATH_CAPACITY, address.sun_path.len());
    }

    // UNA-1: the longest path `sun_path` can hold with its terminator.
    #[test]
    fn unix_socket_path_accepts_the_longest_path_sun_path_holds() {
        let longest = format!("/{}", "a".repeat(SUN_PATH_CAPACITY - 2));
        let path = longest
            .parse::<crate::UnixSocketPath>()
            .expect("the longest path is accepted");
        assert!(encode_sockaddr(path.as_path()).is_ok());
    }

    // UNA-1: the command line's bind wildcard is no endpoint.
    #[test]
    fn unix_datagram_addr_rejects_the_bind_wildcard() {
        assert_eq!(
            "unix://*".parse::<crate::UnixDatagramAddr>(),
            Err(crate::ParseUnixDatagramAddrError::Rejected {
                text: "unix://*".to_owned(),
                source: crate::UnixSocketPathError::Relative(PathBuf::from("*")),
            })
        );
    }

    // UNA-2: the vsock carrier's `unix:` form is not a Unix datagram endpoint.
    #[test]
    fn unix_datagram_addr_requires_its_prefix() {
        let error = "unix:/tmp/a"
            .parse::<crate::UnixDatagramAddr>()
            .expect_err("text without the prefix is rejected");
        assert!(matches!(
            &error,
            crate::ParseUnixDatagramAddrError::MissingPrefix { text } if text == "unix:/tmp/a"
        ));
        assert!(error.to_string().contains("unix:/tmp/a"), "{error}");
    }

    // UNA-2, UNA-3: the text form parses back to the same value.
    #[test]
    fn unix_datagram_addr_text_round_trips() {
        let address = unix_datagram_addr("unix:///tmp/chrysalis.sock");
        assert_eq!(address.to_string(), "unix:///tmp/chrysalis.sock");
        assert_eq!(unix_datagram_addr(&address.to_string()), address);
    }

    // UNA-3: equality compares the path's bytes, not its components.
    #[test]
    fn unix_socket_path_compares_bytes() {
        assert_ne!(
            unix_datagram_addr("unix:///tmp//a.sock"),
            unix_datagram_addr("unix:///tmp/a.sock")
        );
    }

    // UNA-4: the endpoint encodes in the `unixgram` scheme as its path bytes.
    #[test]
    fn unix_datagram_addr_encodes_golden_bytes() {
        let address = DatagramAddr::from(unix_datagram_addr("unix:///tmp/a.sock"));
        assert_eq!(address.scheme(), "unixgram");
        assert_eq!(address.opaque(), b"/tmp/a.sock");
    }

    // UNA-4: a bound socket receives at its endpoint's encoding.
    #[tokio::test]
    async fn unix_datagram_addr_reaches_a_bound_socket() {
        // A fixed absolute base, so the endpoint fits `sun_path` whatever
        // `TMPDIR` or the working directory is.
        let endpoint_path = |label: &str| {
            let id = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
            PathBuf::from(format!(
                "/tmp/chrysalis-{label}-{}-{id}.sock",
                std::process::id()
            ))
        };
        // Unlinks a bound path when this test returns or unwinds.
        struct RemoveOnDrop(PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let sender_path = endpoint_path("endpoint-sender");
        let receiver_path = endpoint_path("endpoint-receiver");
        let sender = UnixDatagramSocket::bind(&sender_path).expect("bind sender Unix socket");
        let _sender_cleanup = RemoveOnDrop(sender_path);
        let receiver = UnixDatagramSocket::bind(&receiver_path).expect("bind receiver Unix socket");
        let _receiver_cleanup = RemoveOnDrop(receiver_path.clone());
        let destination = DatagramAddr::from(crate::UnixDatagramAddr::from(
            crate::UnixSocketPath::try_from(receiver_path.as_path())
                .expect("socket path is an endpoint"),
        ));
        let transmit = DatagramTransmit {
            destination: &destination,
            contents: b"endpoint",
            segment_size: None,
            ecn: None,
            source_ip: None,
        };
        timeout(
            Duration::from_secs(5),
            poll_fn(|cx| sender.poll_send_ready(cx, &transmit)),
        )
        .await
        .expect("Unix send readiness timed out")
        .expect("wait for Unix send readiness");
        sender
            .try_send_transmit(&transmit)
            .expect("send to Unix endpoint");
        let mut buffer = [0; 64];
        let (len, _) = timeout(Duration::from_secs(5), receiver.recv_from(&mut buffer))
            .await
            .expect("no datagram arrived at the Unix endpoint")
            .expect("receive at Unix endpoint");
        assert_eq!(&buffer[..len], b"endpoint");
    }

    fn socket_path(label: &str) -> PathBuf {
        let id = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "chrysalis-{label}-{}-{id}.sock",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn round_trip_preserves_boundaries_and_source_addresses() {
        let first_path = socket_path("first");
        let second_path = socket_path("second");
        let first = UnixDatagramSocket::bind(&first_path).expect("bind first Unix socket");
        let second = UnixDatagramSocket::bind(&second_path).expect("bind second Unix socket");
        let mut buffer = [0; 64];
        let request = DatagramTransmit {
            destination: second.local_addr(),
            contents: b"request",
            segment_size: None,
            ecn: None,
            source_ip: None,
        };

        poll_fn(|cx| first.poll_send_ready(cx, &request))
            .await
            .expect("wait for Unix request send readiness");
        first
            .try_send_transmit(&request)
            .expect("send Unix request");
        let (request_len, request_source) = second
            .recv_from(&mut buffer)
            .await
            .expect("receive Unix request");
        assert_eq!(&buffer[..request_len], b"request");
        assert_eq!(&request_source, first.local_addr());
        let response = DatagramTransmit {
            destination: &request_source,
            contents: b"response",
            segment_size: None,
            ecn: None,
            source_ip: None,
        };

        poll_fn(|cx| second.poll_send_ready(cx, &response))
            .await
            .expect("wait for Unix response send readiness");
        second
            .try_send_transmit(&response)
            .expect("send Unix response");
        let (response_len, response_source) = first
            .recv_from(&mut buffer)
            .await
            .expect("receive Unix response");
        assert_eq!(&buffer[..response_len], b"response");
        assert_eq!(&response_source, second.local_addr());

        drop(first);
        drop(second);
        tokio::fs::remove_file(first_path)
            .await
            .expect("remove first Unix socket");
        tokio::fs::remove_file(second_path)
            .await
            .expect("remove second Unix socket");
    }

    #[tokio::test]
    async fn segmented_send_preserves_datagram_boundaries() {
        let first_path = socket_path("segmented-first");
        let second_path = socket_path("segmented-second");
        let first = UnixDatagramSocket::bind(&first_path).expect("bind first Unix socket");
        let second = UnixDatagramSocket::bind(&second_path).expect("bind second Unix socket");
        let segment_size = 1_200;
        let payload = (0..4)
            .flat_map(|index| std::iter::repeat_n(index, segment_size))
            .collect::<Vec<_>>();
        let transmit = DatagramTransmit {
            destination: second.local_addr(),
            contents: &payload,
            segment_size: Some(segment_size),
            ecn: None,
            source_ip: None,
        };
        assert_eq!(first.max_transmit_segments(), DATAGRAM_BATCH_SIZE);
        let mut buffer = vec![0; segment_size];
        let mut sent = 0;
        while sent < transmit.segment_count() {
            let remaining = DatagramTransmit {
                contents: &payload[sent * segment_size..],
                ..transmit
            };
            poll_fn(|cx| first.poll_send_ready(cx, &remaining))
                .await
                .expect("wait for segmented Unix send readiness");
            let accepted = first
                .try_send_transmit(&remaining)
                .expect("send segmented Unix payload prefix");
            for expected in sent..sent + accepted {
                let (len, source) = second
                    .recv_from(&mut buffer)
                    .await
                    .expect("receive Unix datagram segment");
                assert_eq!(source, *first.local_addr());
                assert_eq!(len, segment_size);
                assert_eq!(&buffer[..len], vec![expected as u8; segment_size]);
            }
            sent += accepted;
        }

        drop(first);
        drop(second);
        tokio::fs::remove_file(first_path)
            .await
            .expect("remove first Unix socket");
        tokio::fs::remove_file(second_path)
            .await
            .expect("remove second Unix socket");
    }

    #[tokio::test]
    async fn shutdown_wakes_receive_rejects_sends_and_joins() {
        let path = socket_path("shutdown");
        let transport =
            Arc::new(UnixDatagramSocket::bind(&path).expect("bind Unix datagram socket"));
        let destination = transport.local_addr().clone();
        let receiver_transport = transport.clone();
        let receiver = tokio::spawn(async move {
            let mut buffer = [0; 64];
            receiver_transport.recv_from(&mut buffer).await
        });
        tokio::task::yield_now().await;

        transport.shutdown();
        transport.shutdown();
        timeout(Duration::from_secs(1), transport.join())
            .await
            .expect("join timed out");
        let error = timeout(Duration::from_secs(1), receiver)
            .await
            .expect("receive task timed out")
            .expect("receive task failed")
            .expect_err("receive must fail after shutdown");
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(
            transport
                .try_send_to(b"after shutdown", &destination)
                .expect_err("send after shutdown must fail")
                .kind(),
            io::ErrorKind::BrokenPipe
        );

        tokio::fs::remove_file(path)
            .await
            .expect("remove Unix socket");
    }
}
