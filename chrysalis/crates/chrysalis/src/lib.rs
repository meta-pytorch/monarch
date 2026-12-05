/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Embeddable distributed process namespace and transport.
//!
//! ## From a process ID to a carrier address
//!
//! Alice calls [`Node::dial`] with Bob's certificate-derived [`Pid`]. The
//! namespace gives her a set of [`Locator`]s. Each tells her where to send the
//! next datagram, and a lower priority number is tried first.
//!
//! ```text
//! Bob's Pid                              who Alice wants to reach
//!     │ namespace lookup
//!     ▼
//! Locator { address, priority }          which next hop to try
//!     │ address
//!     ▼
//! DatagramAddr { scheme, opaque bytes }  what the carrier sends to
//!     │
//!     ├─ udp       UdpDatagramAddr       udp://192.0.2.10:5001
//!     │            bytes: IP family, IP and port
//!     │                   IPv6 adds flow information and scope ID
//!     │
//!     ├─ unixgram  UnixDatagramAddr      unix:///tmp/bob.sock
//!     │            bytes: /tmp/bob.sock
//!     │
//!     ├─ vsock     VsockDatagramAddr     vsock:native:2:5001
//!     │            bytes: native:2:5001
//!     │
//!     └─ inproc    InprocAddr            assigned within the process
//!                  bytes: network ID and endpoint ID, eight bytes each
//! ```
//!
//! If Alice and Bob are in separate Firecracker guests on one host, Alice's
//! locator for Bob can name the Relay at host CID 2, port 5001. Relay's next
//! hop toward Bob can use the name from Bob's existing vsock connection.
//! Bob's PID is the same at both hops. A [`DatagramSocketSet`] chooses its
//! socket using the scheme in each [`DatagramAddr`].
//!
//! ## Carriers
//!
//! On Linux, `VmCarriers` configures the sockets a node uses in a VM
//! deployment. The `carriers` module walks through Relay 2's setup.

mod carriers;
mod link_protocol;
mod node;
mod socket;

#[cfg(target_os = "linux")]
pub use carriers::vm::BoundAddr;
#[cfg(target_os = "linux")]
pub use carriers::vm::GuestListeners;
#[cfg(target_os = "linux")]
pub use carriers::vm::GuestListenersError;
#[cfg(target_os = "linux")]
pub use carriers::vm::HostDialAddr;
#[cfg(target_os = "linux")]
pub use carriers::vm::HostDialAddrError;
#[cfg(target_os = "linux")]
pub use carriers::vm::Parent;
#[cfg(target_os = "linux")]
pub use carriers::vm::ParentError;
#[cfg(target_os = "linux")]
pub use carriers::vm::VmCarriers;
pub use chrysalis_core as core;
pub use chrysalis_core::CID_LEN;
pub use chrysalis_core::ConnectionKey;
pub use chrysalis_core::InitialNonce;
pub use chrysalis_core::LinkContext;
pub use chrysalis_core::LinkId;
pub use chrysalis_core::LinkSide;
pub use chrysalis_core::ParsePidPrefixError;
pub use chrysalis_core::Pid;
pub use chrysalis_core::PidPrefix;
pub use chrysalis_core::RoutedCid;
pub use chrysalis_core::target_pid;
pub use chrysalis_nameserver as nameserver;
pub use chrysalis_nameserver::ChildLinkServer;
pub use chrysalis_nameserver::DEFAULT_ENUMERATION_PAGE_SIZE;
pub use chrysalis_nameserver::EnumerationCursor;
pub use chrysalis_nameserver::EnumerationPage;
pub use chrysalis_nameserver::EnumerationResult;
pub use chrysalis_nameserver::KeyError;
pub use chrysalis_nameserver::LabelError;
pub use chrysalis_nameserver::LabelKey;
pub use chrysalis_nameserver::LabelValue;
pub use chrysalis_nameserver::Labels;
pub use chrysalis_nameserver::Locator;
pub use chrysalis_nameserver::MAX_ENUMERATION_PAGE_SIZE;
pub use chrysalis_nameserver::NAMESERVER_LINK_PROTOCOL;
pub use chrysalis_nameserver::NameserverService;
pub use chrysalis_nameserver::NamespaceConfig;
pub use chrysalis_nameserver::ParentEndpoint;
pub use chrysalis_nameserver::ParentIdentity;
pub use chrysalis_nameserver::ParentLinkManager;
pub use chrysalis_nameserver::ParentManagerError;
pub use chrysalis_nameserver::ParentManagerStatus;
pub use chrysalis_nameserver::ProcEntry;
pub use chrysalis_nameserver::Resolution;
pub use chrysalis_nameserver::ResolveConsistency;
pub use chrysalis_nameserver::Revision;
pub use chrysalis_nameserver::UpstreamNameserver;
pub use chrysalis_nameserver::VERSION_1;
pub use chrysalis_nameserver::VERSION_2;
pub use chrysalis_nameserver::VERSION_3;
pub use chrysalis_nameserver::VersionRange;
pub use chrysalis_transport as transport;
pub use chrysalis_transport::DatagramAddr;
pub use chrysalis_transport::DatagramSocket;
pub use chrysalis_transport::DatagramSocketSet;
pub use chrysalis_transport::DatagramSwitch;
pub use chrysalis_transport::DropReason;
pub use chrysalis_transport::ForwardDisposition;
pub use chrysalis_transport::IncomingStream;
pub use chrysalis_transport::InprocAddr;
pub use chrysalis_transport::InprocNetwork;
pub use chrysalis_transport::InprocSocket;
pub use chrysalis_transport::LINK_LOCAL_PROTOCOL_ID_LEN;
pub use chrysalis_transport::LinkLocalError;
pub use chrysalis_transport::LinkLocalMux;
pub use chrysalis_transport::LinkLocalProtocol;
pub use chrysalis_transport::LinkLocalProtocolId;
pub use chrysalis_transport::ParseUdpDatagramAddrError;
pub use chrysalis_transport::ParseUdpEndpointBindError;
#[cfg(unix)]
pub use chrysalis_transport::ParseUnixDatagramAddrError;
pub use chrysalis_transport::QuicConfig;
pub use chrysalis_transport::QuicConnectionStats;
pub use chrysalis_transport::QuicIdentity;
pub use chrysalis_transport::QuicIoStats;
pub use chrysalis_transport::QuicTransport;
pub use chrysalis_transport::QuicTransportError;
pub use chrysalis_transport::ReceiveOptions;
pub use chrysalis_transport::ReceiveStatus;
pub use chrysalis_transport::RecvFrom;
pub use chrysalis_transport::RecvStream;
pub use chrysalis_transport::Route;
pub use chrysalis_transport::RouteGate;
pub use chrysalis_transport::Router;
pub use chrysalis_transport::SendStream;
pub use chrysalis_transport::Stream;
pub use chrysalis_transport::SwitchSocket;
pub use chrysalis_transport::UdpDatagramAddr;
pub use chrysalis_transport::UdpDatagramAddrError;
pub use chrysalis_transport::UdpEndpointBind;
pub use chrysalis_transport::UdpEndpointBindError;
pub use chrysalis_transport::UdpSocket;
#[cfg(unix)]
pub use chrysalis_transport::UnixDatagramAddr;
#[cfg(unix)]
pub use chrysalis_transport::UnixDatagramSocket;
#[cfg(unix)]
pub use chrysalis_transport::UnixSocketPath;
#[cfg(unix)]
pub use chrysalis_transport::UnixSocketPathError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VMADDR_CID_ANY;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VMADDR_CID_HOST;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VMADDR_PORT_ANY;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VSOCK_SCHEME;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockCid;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockCidError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockDatagramAddr;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockDatagramAddrError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockDatagramSocket;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockDialAddr;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockDialAddrError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockFormError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockListenAddr;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockListenAddrError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockListenCid;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockNodeName;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockNodeNameError;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockPort;
#[cfg(target_os = "linux")]
pub use chrysalis_transport::VsockPortError;
pub use chrysalis_transport::certificate_pid;
pub use chrysalis_transport::describe_datagram_addr;
pub use node::Node;
pub use node::NodeConfig;
pub use node::NodeError;
pub use node::TransportConfig;
