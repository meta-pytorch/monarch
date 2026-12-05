/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Carrier-neutral QUIC transport for Chrysalis.

mod datagram;
mod inproc;
mod link_local;
mod packet_io;
mod quic_transport;
mod route;
mod shutdown;
mod socket_set;
mod switch;
mod udp;
#[cfg(unix)]
mod unix;
#[cfg(target_os = "linux")]
mod vsock;

pub use chrysalis_transport_core::ReceiveOptions;
pub use chrysalis_transport_core::ReceiveStatus;
pub use datagram::DatagramAddr;
pub use datagram::DatagramRecvMeta;
pub use datagram::DatagramSocket;
pub use datagram::DatagramTransmit;
pub use datagram::RecvFrom;
pub use datagram::describe_datagram_addr;
pub use inproc::InprocAddr;
pub use inproc::InprocNetwork;
pub use inproc::InprocSocket;
pub use link_local::LINK_LOCAL_PROTOCOL_ID_LEN;
pub use link_local::LinkLocalError;
pub use link_local::LinkLocalMux;
pub use link_local::LinkLocalProtocol;
pub use link_local::LinkLocalProtocolId;
pub use quic_transport::IncomingStream;
pub use quic_transport::QuicConfig;
pub use quic_transport::QuicConfigError;
pub use quic_transport::QuicConnectionStats;
pub use quic_transport::QuicIdentity;
pub use quic_transport::QuicIoStats;
pub use quic_transport::QuicTransport;
pub use quic_transport::QuicTransportError;
pub use quic_transport::RecvStream;
pub use quic_transport::SendStream;
pub use quic_transport::Stream;
pub use quic_transport::certificate_pid;
pub use route::DropReason;
pub use route::ForwardDisposition;
pub use route::Route;
pub use route::RouteGate;
pub use route::Router;
pub use socket_set::DatagramSocketSet;
pub use switch::DatagramSwitch;
pub use switch::SwitchSocket;
pub use udp::ParseUdpDatagramAddrError;
pub use udp::ParseUdpEndpointBindError;
pub use udp::UdpDatagramAddr;
pub use udp::UdpDatagramAddrError;
pub use udp::UdpEndpointBind;
pub use udp::UdpEndpointBindError;
pub use udp::UdpSocket;
#[cfg(unix)]
pub use unix::ParseUnixDatagramAddrError;
#[cfg(unix)]
pub use unix::UnixDatagramAddr;
#[cfg(unix)]
pub use unix::UnixDatagramSocket;
#[cfg(unix)]
pub use unix::UnixSocketPath;
#[cfg(unix)]
pub use unix::UnixSocketPathError;
#[cfg(target_os = "linux")]
pub use vsock::VMADDR_CID_ANY;
#[cfg(target_os = "linux")]
pub use vsock::VMADDR_CID_HOST;
#[cfg(target_os = "linux")]
pub use vsock::VMADDR_PORT_ANY;
#[cfg(target_os = "linux")]
pub use vsock::VSOCK_SCHEME;
#[cfg(target_os = "linux")]
pub use vsock::VsockCid;
#[cfg(target_os = "linux")]
pub use vsock::VsockCidError;
#[cfg(target_os = "linux")]
pub use vsock::VsockDatagramAddr;
#[cfg(target_os = "linux")]
pub use vsock::VsockDatagramAddrError;
#[cfg(target_os = "linux")]
pub use vsock::VsockDatagramSocket;
#[cfg(target_os = "linux")]
pub use vsock::VsockDialAddr;
#[cfg(target_os = "linux")]
pub use vsock::VsockDialAddrError;
#[cfg(target_os = "linux")]
pub use vsock::VsockFormError;
#[cfg(target_os = "linux")]
pub use vsock::VsockListenAddr;
#[cfg(target_os = "linux")]
pub use vsock::VsockListenAddrError;
#[cfg(target_os = "linux")]
pub use vsock::VsockListenCid;
#[cfg(target_os = "linux")]
pub use vsock::VsockNodeName;
#[cfg(target_os = "linux")]
pub use vsock::VsockNodeNameError;
#[cfg(target_os = "linux")]
pub use vsock::VsockPort;
#[cfg(target_os = "linux")]
pub use vsock::VsockPortError;
