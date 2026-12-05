/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A Chrysalis carrier that sends each datagram in one UDP packet.
//!
//! Alice and Bob run on the same host. Bob calls [`UdpSocket::bind`] with a
//! loopback IP and port 0, so the system chooses his port. He reads the bound
//! [`SocketAddr`] through [`UdpSocket::address`], makes a [`UdpDatagramAddr`]
//! from it, and gives Alice its text. Alice parses that text and converts the
//! endpoint to a [`DatagramAddr`], the address that [`DatagramSocket`] uses
//! for sends and receives across carriers.
//!
//! If the system picks port 5001, Bob's address goes through these forms:
//!
//! ```text
//! Bob's bind request    127.0.0.1:0
//! Bob's bound address   127.0.0.1:5001
//! Text Bob hands Alice  udp://127.0.0.1:5001
//!
//! Alice's DatagramAddr:
//!   scheme             udp
//!   bytes              04         7f 00 00 01   13 89
//!                      IPv4 tag   127.0.0.1     port 5001 (big-endian)
//! ```
//!
//! When Alice sends, `UdpSocket` reads the destination bytes and gives the
//! recovered IP and port to the kernel. The UDP payload is her datagram.
//! When Bob receives it, his socket encodes Alice's source IP and port in
//! the same layout. Bob can pass that source address to
//! [`DatagramSocket::try_send_to`] to reply.
//!
//! ## UDP address invariants
//!
//! - **UDA-1 (peer-endpoint).** A [`UdpDatagramAddr`] has a specific IP and a
//!   nonzero port. Parsing text and converting a [`SocketAddr`] use the same
//!   check, which treats IPv4-mapped wildcards as unspecified.
//! - **UDA-2 (one-spelling).** [`UdpDatagramAddr::PREFIX`] defines `udp://`
//!   for parsing and formatting endpoints and displaying decoded UDP addresses
//!   in diagnostics.
//! - **UDA-3 (text-round-trip).** Formatting an address and parsing it back
//!   preserves the IP, port, and IPv6 scope ID. Text omits IPv6 flow information,
//!   so parsing sets it to zero.
//! - **UDA-4 (binary-encoding).** Converting a peer address to a [`DatagramAddr`]
//!   uses the same `udp` byte format that [`UdpSocket`] reads for send
//!   destinations and writes when reporting the source of a received datagram.
//! - **UDA-5 (endpoint-bind).** A [`UdpEndpointBind`] has a specific IP and any
//!   port. Parsing text and converting a [`SocketAddr`] use the same check,
//!   which treats IPv4-mapped wildcards as unspecified, so binding one keeps a
//!   specific IP and its bound address is a [`UdpDatagramAddr`].
//! - **UDA-6 (endpoint-bind-text).** Formatting a [`UdpEndpointBind`] and
//!   parsing it back preserves the IP, port, and IPv6 scope ID. Text omits IPv6
//!   flow information, so parsing sets it to zero.

use std::io;
use std::io::IoSliceMut;
use std::net::AddrParseError;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::str::FromStr;
use std::task::Context;
use std::task::Poll;

use tokio::io::ReadBuf;

use crate::DatagramAddr;
use crate::DatagramRecvMeta;
use crate::DatagramSocket;
use crate::DatagramTransmit;
use crate::datagram::DATAGRAM_BATCH_SIZE;
use crate::shutdown::ShutdownState;

/// The IP address and port of a UDP peer.
///
/// A peer endpoint requires a specific IP and a nonzero port (UDA-1).
/// Bind requests use [`SocketAddr`], where a wildcard can bind all local
/// addresses and port 0 lets the system choose a port. A bind whose bound
/// address the node advertises is a [`UdpEndpointBind`].
///
/// The text form starts with `udp://`. In `udp://127.0.0.1:5001`,
/// the address points back to the host that sends to it. IPv6 addresses go
/// in brackets. In `udp://[fe80::1%7]:5001`, the optional decimal scope
/// ID `%7` selects interface 7 on the host that sends to it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, derive_more::Display)]
#[display("{}{_0}", Self::PREFIX)]
pub struct UdpDatagramAddr(SocketAddr);

impl UdpDatagramAddr {
    /// The prefix of a UDP endpoint's text form (UDA-2).
    pub const PREFIX: &str = "udp://";

    /// Returns the endpoint's socket address.
    pub const fn socket_addr(&self) -> SocketAddr {
        self.0
    }
}

impl TryFrom<SocketAddr> for UdpDatagramAddr {
    /// The rejected socket address and which endpoint check it failed.
    type Error = UdpDatagramAddrError;

    /// Converts a socket address to a UDP peer endpoint (UDA-1).
    ///
    /// # Errors
    ///
    /// Returns [`UdpDatagramAddrError::UnspecifiedIp`] for a wildcard IP,
    /// including `::ffff:0.0.0.0`. With a specific IP, port 0 returns
    /// [`UdpDatagramAddrError::PortZero`].
    fn try_from(address: SocketAddr) -> Result<Self, Self::Error> {
        // UDA-1: the IP is checked first, so `0.0.0.0:0` reports its IP. The
        // canonical form counts `::ffff:0.0.0.0`, which Linux treats as the
        // IPv4 wildcard.
        if address.ip().to_canonical().is_unspecified() {
            return Err(UdpDatagramAddrError::UnspecifiedIp(address));
        }
        if address.port() == 0 {
            return Err(UdpDatagramAddrError::PortZero(address));
        }
        Ok(Self(address))
    }
}

impl FromStr for UdpDatagramAddr {
    /// The rejected text and why it could not be parsed as a UDP peer endpoint.
    type Err = ParseUdpDatagramAddrError;

    /// Parses a UDP peer endpoint such as `udp://127.0.0.1:5001` (UDA-1, UDA-2).
    ///
    /// # Errors
    ///
    /// Returns [`ParseUdpDatagramAddrError::MissingPrefix`] if the text does
    /// not start with `udp://`, or [`ParseUdpDatagramAddrError::InvalidSocketAddr`]
    /// if the rest does not parse as a [`SocketAddr`]. If the address has a
    /// wildcard IP or port 0, [`ParseUdpDatagramAddrError::Rejected`] carries
    /// the error from `TryFrom<SocketAddr>`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let address = text.strip_prefix(Self::PREFIX).ok_or_else(|| {
            ParseUdpDatagramAddrError::MissingPrefix {
                text: text.to_owned(),
            }
        })?;
        let address = SocketAddr::from_str(address).map_err(|source| {
            ParseUdpDatagramAddrError::InvalidSocketAddr {
                text: text.to_owned(),
                source,
            }
        })?;
        Self::try_from(address).map_err(|source| ParseUdpDatagramAddrError::Rejected {
            text: text.to_owned(),
            source,
        })
    }
}

/// Encodes the endpoint in the `udp` scheme (UDA-4).
impl From<UdpDatagramAddr> for DatagramAddr {
    fn from(address: UdpDatagramAddr) -> Self {
        udp_addr(address.0)
    }
}

/// Why a [`SocketAddr`] is not a [`UdpDatagramAddr`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum UdpDatagramAddrError {
    /// The IP is unspecified in canonical form, so it names no host.
    #[error("UDP endpoint {0} has an unspecified IP")]
    UnspecifiedIp(SocketAddr),
    /// The port is 0, which can't receive datagrams.
    #[error("UDP endpoint {0} has port 0")]
    PortZero(SocketAddr),
}

/// Why text is not a [`UdpDatagramAddr`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ParseUdpDatagramAddrError {
    /// The text does not start with [`UdpDatagramAddr::PREFIX`].
    #[error("UDP endpoint {text:?} does not start with {prefix}", prefix = UdpDatagramAddr::PREFIX)]
    MissingPrefix {
        /// The rejected text.
        text: String,
    },
    /// The text after the prefix is not an IP and port.
    #[error("UDP endpoint {text:?} does not name an IP and port")]
    InvalidSocketAddr {
        /// The rejected text.
        text: String,
        /// Why the socket address did not parse.
        #[source]
        source: AddrParseError,
    },
    /// The address is not one a peer can send to.
    #[error("UDP endpoint {text:?} is not a peer endpoint")]
    Rejected {
        /// The rejected text.
        text: String,
        /// Which part of the address was rejected.
        #[source]
        source: UdpDatagramAddrError,
    },
}

/// A UDP bind request for a node that advertises its socket's bound address.
///
/// The IP must be specific (UDA-5). Port 0 lets the system choose a port.
/// If Bob binds `127.0.0.1:0` and gets port 5001, he reads
/// `127.0.0.1:5001` from [`UdpSocket::address`], converts it to a
/// [`UdpDatagramAddr`], and advertises `udp://127.0.0.1:5001` to peers on
/// the same host.
///
/// The bind request is written `ip:port`, with IPv6 addresses in brackets.
/// Use a plain [`SocketAddr`] when binding a wildcard and learning the
/// advertised address separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, derive_more::Display)]
pub struct UdpEndpointBind(SocketAddr);

impl UdpEndpointBind {
    /// Returns the address to bind.
    pub const fn socket_addr(self) -> SocketAddr {
        self.0
    }
}

impl TryFrom<SocketAddr> for UdpEndpointBind {
    /// The rejected socket address.
    type Error = UdpEndpointBindError;

    /// Converts a socket address to an endpoint bind (UDA-5).
    ///
    /// # Errors
    ///
    /// Returns [`UdpEndpointBindError::UnspecifiedIp`] for a wildcard IP,
    /// including `::ffff:0.0.0.0`.
    fn try_from(address: SocketAddr) -> Result<Self, Self::Error> {
        // UDA-5: the canonical form counts `::ffff:0.0.0.0`, which Linux binds
        // as the IPv4 wildcard.
        if address.ip().to_canonical().is_unspecified() {
            return Err(UdpEndpointBindError::UnspecifiedIp(address));
        }
        Ok(Self(address))
    }
}

impl FromStr for UdpEndpointBind {
    /// The rejected text and why it could not be parsed as an endpoint bind.
    type Err = ParseUdpEndpointBindError;

    /// Parses an endpoint bind such as `127.0.0.1:0` (UDA-5, UDA-6).
    ///
    /// # Errors
    ///
    /// Returns [`ParseUdpEndpointBindError::InvalidSocketAddr`] if the text is
    /// not a [`SocketAddr`]. If the address has a wildcard IP,
    /// [`ParseUdpEndpointBindError::Rejected`] carries the error from
    /// `TryFrom<SocketAddr>`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let address = SocketAddr::from_str(text).map_err(|source| {
            ParseUdpEndpointBindError::InvalidSocketAddr {
                text: text.to_owned(),
                source,
            }
        })?;
        Self::try_from(address).map_err(|source| ParseUdpEndpointBindError::Rejected {
            text: text.to_owned(),
            source,
        })
    }
}

/// Why a [`SocketAddr`] is not a [`UdpEndpointBind`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum UdpEndpointBindError {
    /// The IP is unspecified in canonical form, so the bound address would
    /// name no host.
    #[error("UDP bind {0} must name a specific IP")]
    UnspecifiedIp(SocketAddr),
}

/// Why text is not a [`UdpEndpointBind`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ParseUdpEndpointBindError {
    /// The text is not an IP and port.
    #[error("UDP bind {text:?} does not name an IP and port")]
    InvalidSocketAddr {
        /// The rejected text.
        text: String,
        /// Why the socket address did not parse.
        #[source]
        source: AddrParseError,
    },
    /// The address is not one a node can advertise.
    #[error("UDP bind {text:?} is not an endpoint bind")]
    Rejected {
        /// The rejected text.
        text: String,
        /// Which part of the address was rejected.
        #[source]
        source: UdpEndpointBindError,
    },
}

/// A UDP datagram binding.
#[derive(Debug)]
pub struct UdpSocket {
    socket: Option<tokio::net::UdpSocket>,
    address: SocketAddr,
    datagram_addr: DatagramAddr,
    shutdown_state: ShutdownState,
}

impl UdpSocket {
    /// Binds a UDP socket.
    pub async fn bind(address: SocketAddr) -> io::Result<Self> {
        let socket = tokio::net::UdpSocket::bind(address).await?;
        let address = socket.local_addr()?;
        Ok(Self {
            socket: Some(socket),
            address,
            datagram_addr: udp_addr(address),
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

    /// Returns the bound UDP address.
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Transfers the bound socket to a runtime-neutral UDP driver.
    pub fn into_std(mut self) -> io::Result<std::net::UdpSocket> {
        self.shutdown_state.shutdown();
        self.shutdown_state.terminate();
        self.socket
            .take()
            .expect("live UDP socket should own its Tokio binding")
            .into_std()
    }

    /// Encodes a socket's own or a received UDP address.
    ///
    /// A peer endpoint is encoded with `DatagramAddr::from(UdpDatagramAddr)`.
    pub fn datagram_addr(address: SocketAddr) -> DatagramAddr {
        udp_addr(address)
    }
}

impl DatagramSocket for UdpSocket {
    fn shutdown(&self) {
        UdpSocket::shutdown(self);
    }

    fn join(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(UdpSocket::join(self))
    }

    fn local_addr(&self) -> &DatagramAddr {
        &self.datagram_addr
    }

    fn try_send_to(&self, datagram: &[u8], destination: &DatagramAddr) -> io::Result<()> {
        match self.try_send_transmit(&DatagramTransmit {
            destination,
            contents: datagram,
            segment_size: None,
            ecn: None,
            source_ip: None,
        })? {
            0 => Err(io::ErrorKind::WouldBlock.into()),
            1 => Ok(()),
            _ => unreachable!("one datagram transmit accepted multiple datagrams"),
        }
    }

    fn try_send_transmit(&self, transmit: &DatagramTransmit<'_>) -> io::Result<usize> {
        if !self.shutdown_state.is_running() {
            return Err(shutdown_error("UDP transport is shut down"));
        }
        let destination = decode_udp_addr(transmit.destination)?;
        let segment_size = transmit.segment_size.unwrap_or(transmit.contents.len());
        if segment_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP segment size must be nonzero",
            ));
        }
        let mut sent = 0;
        for datagram in transmit.contents.chunks(segment_size) {
            match self.socket().try_send_to(datagram, destination) {
                Ok(written) if written == datagram.len() => sent += 1,
                Ok(_) => {
                    if sent > 0 {
                        return Ok(sent);
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "UDP send accepted a partial datagram",
                    ));
                }
                Err(error) if sent > 0 || error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(sent);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(sent)
    }

    fn poll_send_ready(
        &self,
        cx: &mut Context<'_>,
        _transmit: &DatagramTransmit<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("UDP transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("UDP transport is shut down")));
        }
        self.socket().poll_send_ready(cx)
    }

    fn poll_recv_from(
        &self,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<DatagramAddr>> {
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("UDP transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        if !self.shutdown_state.is_running() {
            return Poll::Ready(Err(shutdown_error("UDP transport is shut down")));
        }
        match self.socket().poll_recv_from(cx, buffer) {
            Poll::Ready(Ok(source)) => Poll::Ready(Ok(udp_addr(source))),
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
            return Poll::Ready(Err(shutdown_error("UDP transport is shut down")));
        }
        self.shutdown_state.register_waker(cx.waker());
        let capacity = buffers.len().min(meta.len()).min(DATAGRAM_BATCH_SIZE);
        if capacity == 0 {
            return Poll::Ready(Ok(0));
        }
        let mut count = 0;
        while count < capacity {
            let mut buffer = ReadBuf::new(&mut buffers[count]);
            match self.socket().poll_recv_from(cx, &mut buffer) {
                Poll::Ready(Ok(source)) => {
                    let len = buffer.filled().len();
                    meta[count] = DatagramRecvMeta {
                        source: udp_addr(source),
                        len,
                        stride: len,
                        ecn: None,
                        destination_ip: None,
                    };
                    count += 1;
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending if count == 0 => return Poll::Pending,
                Poll::Pending => return Poll::Ready(Ok(count)),
            }
        }
        Poll::Ready(Ok(count))
    }

    fn max_transmit_segments(&self) -> usize {
        DATAGRAM_BATCH_SIZE
    }

    fn max_receive_segments(&self) -> usize {
        1
    }

    fn may_fragment(&self) -> bool {
        true
    }
}

impl UdpSocket {
    fn socket(&self) -> &tokio::net::UdpSocket {
        self.socket
            .as_ref()
            .expect("UDP socket was transferred to another transport")
    }
}

fn udp_addr(address: SocketAddr) -> DatagramAddr {
    let mut bytes = Vec::new();
    match address {
        SocketAddr::V4(address) => {
            bytes.push(4);
            bytes.extend_from_slice(&address.ip().octets());
            bytes.extend_from_slice(&address.port().to_be_bytes());
        }
        SocketAddr::V6(address) => {
            bytes.push(6);
            bytes.extend_from_slice(&address.ip().octets());
            bytes.extend_from_slice(&address.port().to_be_bytes());
            bytes.extend_from_slice(&address.flowinfo().to_be_bytes());
            bytes.extend_from_slice(&address.scope_id().to_be_bytes());
        }
    }
    DatagramAddr::new("udp", bytes)
}

pub(crate) fn decode_udp_addr(address: &DatagramAddr) -> io::Result<SocketAddr> {
    let bytes = address.opaque();
    match (address.scheme(), bytes.first().copied(), bytes.len()) {
        ("udp", Some(4), 7) => {
            let ip = Ipv4Addr::from(<[u8; 4]>::try_from(&bytes[1..5]).expect("checked length"));
            let port =
                u16::from_be_bytes(<[u8; 2]>::try_from(&bytes[5..7]).expect("checked length"));
            Ok(SocketAddr::V4(SocketAddrV4::new(ip, port)))
        }
        ("udp", Some(6), 27) => {
            let ip = Ipv6Addr::from(<[u8; 16]>::try_from(&bytes[1..17]).expect("checked length"));
            let port =
                u16::from_be_bytes(<[u8; 2]>::try_from(&bytes[17..19]).expect("checked length"));
            let flowinfo =
                u32::from_be_bytes(<[u8; 4]>::try_from(&bytes[19..23]).expect("checked length"));
            let scope_id =
                u32::from_be_bytes(<[u8; 4]>::try_from(&bytes[23..27]).expect("checked length"));
            Ok(SocketAddr::V6(SocketAddrV6::new(
                ip, port, flowinfo, scope_id,
            )))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid UDP datagram address",
        )),
    }
}

fn shutdown_error(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, message)
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    // ── UDP datagram address invariant coverage ──
    // UDA-1: udp_datagram_addr_rejects_unspecified_ips_and_port_zero,
    //        udp_datagram_addr_reaches_a_bound_socket
    // UDA-2: udp_datagram_addr_text_round_trips; outside tests, `"udp://"`
    //        appears in this crate only in `PREFIX`
    // UDA-3: udp_datagram_addr_text_round_trips,
    //        udp_datagram_addr_text_drops_flow_information
    // UDA-4: udp_datagram_addr_encodes_golden_bytes,
    //        udp_datagram_addr_reaches_a_bound_socket; receive side:
    //        structural, both use `udp_addr`;
    //        round_trip_preserves_boundaries_and_source_addresses replies to
    //        a received source
    // UDA-5: udp_endpoint_bind_accepts_specific_ips_with_any_port,
    //        udp_endpoint_bind_rejects_unspecified_ips,
    //        udp_endpoint_bind_binds_an_endpoint
    // UDA-6: udp_endpoint_bind_accepts_specific_ips_with_any_port,
    //        udp_endpoint_bind_text_drops_flow_information

    fn udp_datagram_addr(text: &str) -> crate::UdpDatagramAddr {
        crate::UdpDatagramAddr::try_from(text.parse::<SocketAddr>().expect("parse socket address"))
            .expect("construct UDP endpoint")
    }

    // UDA-4: IPv4 and IPv6 endpoints encode in the existing `udp` layout,
    // IPv6 flow information and scope ID big-endian.
    #[test]
    fn udp_datagram_addr_encodes_golden_bytes() {
        let ipv4 = DatagramAddr::from(udp_datagram_addr("127.0.0.1:5001"));
        assert_eq!(ipv4.scheme(), "udp");
        assert_eq!(ipv4.opaque(), [4, 127, 0, 0, 1, 0x13, 0x89]);

        let ipv6 = DatagramAddr::from(
            crate::UdpDatagramAddr::try_from(SocketAddr::V6(SocketAddrV6::new(
                "fe80::1".parse().expect("parse IPv6 address"),
                5001,
                0x0102_0304,
                7,
            )))
            .expect("construct IPv6 UDP endpoint"),
        );
        assert_eq!(ipv6.scheme(), "udp");
        assert_eq!(
            ipv6.opaque(),
            [
                6, 0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x13, 0x89, 1, 2, 3, 4, 0,
                0, 0, 7,
            ]
        );
    }

    // UDA-2, UDA-3: IPv4, bracketed IPv6 and IPv6 with a decimal scope ID
    // display with the prefix and parse back to the same value.
    #[test]
    fn udp_datagram_addr_text_round_trips() {
        for text in [
            "udp://127.0.0.1:5001",
            "udp://[::1]:5001",
            "udp://[fe80::1%7]:5001",
        ] {
            let address = text
                .parse::<crate::UdpDatagramAddr>()
                .expect("parse UDP endpoint");
            assert_eq!(address.to_string(), text);
            assert_eq!(
                address
                    .to_string()
                    .parse::<crate::UdpDatagramAddr>()
                    .expect("reparse UDP endpoint"),
                address
            );
        }
    }

    // UDA-3: the text form carries the scope ID but not flow information.
    #[test]
    fn udp_datagram_addr_text_drops_flow_information() {
        let ip = "fe80::1".parse().expect("parse IPv6 address");
        let address =
            crate::UdpDatagramAddr::try_from(SocketAddr::V6(SocketAddrV6::new(ip, 5001, 9, 7)))
                .expect("construct IPv6 UDP endpoint");
        let reparsed = address
            .to_string()
            .parse::<crate::UdpDatagramAddr>()
            .expect("reparse UDP endpoint");
        assert_eq!(
            reparsed.socket_addr(),
            SocketAddr::V6(SocketAddrV6::new(ip, 5001, 0, 7))
        );
    }

    // UDA-1, UDA-4: the endpoint of a socket bound to a specific IP is a
    // destination that socket receives datagrams at.
    #[tokio::test]
    async fn udp_datagram_addr_reaches_a_bound_socket() {
        let sender = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind sender UDP socket");
        let receiver = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind receiver UDP socket");
        let destination = DatagramAddr::from(
            crate::UdpDatagramAddr::try_from(receiver.address())
                .expect("bound address is an endpoint"),
        );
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
        .expect("UDP send readiness timed out")
        .expect("wait for UDP send readiness");
        sender
            .try_send_transmit(&transmit)
            .expect("send to UDP endpoint");
        let mut buffer = [0; 64];
        let (len, _) = timeout(Duration::from_secs(5), receiver.recv_from(&mut buffer))
            .await
            .expect("no datagram arrived at the UDP endpoint")
            .expect("receive at UDP endpoint");
        assert_eq!(&buffer[..len], b"endpoint");
    }

    // UDA-5, UDA-6: a specific IP with port 0 or a nonzero port is accepted
    // by both constructors, which agree, and its text round-trips.
    #[test]
    fn udp_endpoint_bind_accepts_specific_ips_with_any_port() {
        for text in [
            "127.0.0.1:0",
            "127.0.0.1:5001",
            "[::1]:0",
            "[::1]:5001",
            "[fe80::1%7]:0",
            "[fe80::1%7]:5001",
        ] {
            let address = text.parse::<SocketAddr>().expect("parse socket address");
            let bind = crate::UdpEndpointBind::try_from(address)
                .expect("a specific IP with any port is an endpoint bind");
            assert_eq!(bind.socket_addr(), address);
            assert_eq!(
                text.parse::<crate::UdpEndpointBind>()
                    .expect("parse endpoint bind"),
                bind
            );
            assert_eq!(bind.to_string(), text, "the text form is a plain ip:port");
            assert_eq!(
                bind.to_string()
                    .parse::<crate::UdpEndpointBind>()
                    .expect("reparse endpoint bind"),
                bind
            );
        }
    }

    // UDA-6: the text form carries the scope ID but not flow information.
    #[test]
    fn udp_endpoint_bind_text_drops_flow_information() {
        let ip = "fe80::1".parse().expect("parse IPv6 address");
        let bind = crate::UdpEndpointBind::try_from(SocketAddr::V6(SocketAddrV6::new(ip, 0, 9, 7)))
            .expect("construct IPv6 endpoint bind");
        let reparsed = bind
            .to_string()
            .parse::<crate::UdpEndpointBind>()
            .expect("reparse endpoint bind");
        assert_eq!(
            reparsed.socket_addr(),
            SocketAddr::V6(SocketAddrV6::new(ip, 0, 0, 7))
        );
    }

    // UDA-5: a wildcard IP, IPv4-mapped included, is rejected by both
    // constructors with the same source; malformed text is rejected as such.
    // Every message names the rejected address or text.
    #[test]
    fn udp_endpoint_bind_rejects_unspecified_ips() {
        use crate::ParseUdpEndpointBindError;
        use crate::UdpEndpointBindError;

        for text in ["0.0.0.0:0", "[::]:0", "[::ffff:0.0.0.0]:0", "0.0.0.0:5001"] {
            let address = text.parse::<SocketAddr>().expect("parse socket address");
            let error =
                crate::UdpEndpointBind::try_from(address).expect_err("a wildcard bind is rejected");
            assert_eq!(error, UdpEndpointBindError::UnspecifiedIp(address));
            assert!(error.to_string().contains(&address.to_string()), "{error}");
            assert!(error.to_string().contains("specific IP"), "{error}");

            let error = text
                .parse::<crate::UdpEndpointBind>()
                .expect_err("wildcard bind text is rejected");
            assert_eq!(
                error,
                ParseUdpEndpointBindError::Rejected {
                    text: text.to_owned(),
                    source: UdpEndpointBindError::UnspecifiedIp(address),
                }
            );
            assert!(error.to_string().contains(text), "{error}");
        }
        for text in ["bogus", "127.0.0.1", "udp://127.0.0.1:0"] {
            let error = text
                .parse::<crate::UdpEndpointBind>()
                .expect_err("text that is not an IP and port is rejected");
            assert!(
                matches!(
                    &error,
                    ParseUdpEndpointBindError::InvalidSocketAddr { text: rejected, .. }
                        if rejected == text
                ),
                "{error:?}"
            );
            assert!(error.to_string().contains(text), "{error}");
        }
    }

    // UDA-5: binding an endpoint bind with port 0 keeps its specific IP and
    // gets a nonzero port, so the bound address is a peer endpoint.
    #[tokio::test]
    async fn udp_endpoint_bind_binds_an_endpoint() {
        let bind = "127.0.0.1:0"
            .parse::<crate::UdpEndpointBind>()
            .expect("parse endpoint bind");
        let socket = UdpSocket::bind(bind.socket_addr())
            .await
            .expect("bind UDP socket");
        let endpoint = crate::UdpDatagramAddr::try_from(socket.address())
            .expect("bound address is an endpoint");
        assert_eq!(endpoint.socket_addr().ip(), bind.socket_addr().ip());
        assert_ne!(endpoint.socket_addr().port(), 0, "the system chose a port");
    }

    // UDA-1: each rejection, on its own input, from both constructors; every
    // message names the rejected address or text.
    #[test]
    fn udp_datagram_addr_rejects_unspecified_ips_and_port_zero() {
        use crate::ParseUdpDatagramAddrError;
        use crate::UdpDatagramAddrError;

        let cases: [(&str, fn(SocketAddr) -> UdpDatagramAddrError); 5] = [
            ("0.0.0.0:5000", UdpDatagramAddrError::UnspecifiedIp),
            ("[::]:5000", UdpDatagramAddrError::UnspecifiedIp),
            ("[::ffff:0.0.0.0]:5000", UdpDatagramAddrError::UnspecifiedIp),
            ("127.0.0.1:0", UdpDatagramAddrError::PortZero),
            ("0.0.0.0:0", UdpDatagramAddrError::UnspecifiedIp),
        ];
        for (text, expected) in cases {
            let address = text.parse::<SocketAddr>().expect("parse socket address");
            let error = crate::UdpDatagramAddr::try_from(address)
                .expect_err("an address no peer can send to is rejected");
            assert_eq!(error, expected(address));
            assert!(error.to_string().contains(&address.to_string()), "{error}");

            let prefixed = format!("udp://{text}");
            let error = prefixed
                .parse::<crate::UdpDatagramAddr>()
                .expect_err("endpoint text no peer can send to is rejected");
            assert_eq!(
                error,
                ParseUdpDatagramAddrError::Rejected {
                    text: prefixed.clone(),
                    source: expected(address),
                }
            );
            assert!(error.to_string().contains(&prefixed), "{error}");
        }

        let error = "127.0.0.1:5000"
            .parse::<crate::UdpDatagramAddr>()
            .expect_err("text without the prefix is rejected");
        assert!(matches!(
            &error,
            ParseUdpDatagramAddrError::MissingPrefix { text } if text == "127.0.0.1:5000"
        ));
        assert!(error.to_string().contains("127.0.0.1:5000"), "{error}");

        let error = "udp://bogus"
            .parse::<crate::UdpDatagramAddr>()
            .expect_err("text that is not an IP and port is rejected");
        assert!(matches!(
            &error,
            ParseUdpDatagramAddrError::InvalidSocketAddr { text, .. } if text == "udp://bogus"
        ));
        assert!(error.to_string().contains("udp://bogus"), "{error}");
    }

    #[tokio::test]
    async fn round_trip_preserves_boundaries_and_source_addresses() {
        let first = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind first UDP socket");
        let second = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind second UDP socket");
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
            .expect("wait for UDP request send readiness");
        first.try_send_transmit(&request).expect("send UDP request");
        let (request_len, request_source) = second
            .recv_from(&mut buffer)
            .await
            .expect("receive UDP request");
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
            .expect("wait for UDP response send readiness");
        second
            .try_send_transmit(&response)
            .expect("send UDP response");
        let (response_len, response_source) = first
            .recv_from(&mut buffer)
            .await
            .expect("receive UDP response");
        assert_eq!(&buffer[..response_len], b"response");
        assert_eq!(&response_source, second.local_addr());
    }

    #[tokio::test]
    async fn segmented_send_preserves_udp_datagram_boundaries() {
        let first = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind first UDP socket");
        let second = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind second UDP socket");
        if first.max_transmit_segments() == 1 {
            return;
        }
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

        poll_fn(|cx| first.poll_send_ready(cx, &transmit))
            .await
            .expect("wait for segmented UDP send readiness");
        let sent = first
            .try_send_transmit(&transmit)
            .expect("send segmented UDP payload");
        assert_eq!(sent, transmit.segment_count());

        let mut storage = vec![0; 65_535 * DATAGRAM_BATCH_SIZE];
        let mut buffers = storage
            .chunks_mut(65_535)
            .map(IoSliceMut::new)
            .collect::<Vec<_>>();
        let mut meta = vec![DatagramRecvMeta::default(); DATAGRAM_BATCH_SIZE];
        let mut segment = 0;
        while segment < 4 {
            let count = poll_fn(|cx| second.poll_recv(cx, &mut buffers, &mut meta))
                .await
                .expect("receive segmented UDP payload");
            for (buffer, received) in buffers[..count].iter().zip(&meta[..count]) {
                for bytes in buffer[..received.len].chunks(received.stride) {
                    assert_eq!(bytes, vec![segment as u8; segment_size]);
                    segment += 1;
                }
            }
        }
        assert_eq!(segment, 4);
    }

    #[tokio::test]
    async fn single_receive_splits_coalesced_udp_datagrams() {
        let first = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind first UDP socket");
        let second = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind second UDP socket");
        if first.max_transmit_segments() == 1 {
            return;
        }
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

        poll_fn(|cx| first.poll_send_ready(cx, &transmit))
            .await
            .expect("wait for segmented UDP send readiness");
        let sent = first
            .try_send_transmit(&transmit)
            .expect("send segmented UDP payload");
        assert_eq!(sent, transmit.segment_count());

        let mut buffer = vec![0; segment_size];
        for expected in 0..4 {
            let (len, source) = second
                .recv_from(&mut buffer)
                .await
                .expect("receive one UDP segment");
            assert_eq!(source, *first.local_addr());
            assert_eq!(len, segment_size);
            assert_eq!(&buffer[..len], vec![expected; segment_size]);
        }
    }

    #[tokio::test]
    async fn shutdown_wakes_receive_rejects_sends_and_joins() {
        let transport = Arc::new(
            UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .await
                .expect("bind UDP socket"),
        );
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
    }
}
