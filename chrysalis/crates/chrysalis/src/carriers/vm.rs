/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The carriers of a node in a VM deployment.
//!
//! Relay 2 joins Relay 1 over UDP. Bob joins Relay 2 over vsock from his VM.
//! On the other host, Alice joins Relay 1 over vsock, and Carol joins Alice
//! over loopback UDP inside the same VM. [`VmCarriers`] describes the sockets
//! each node binds and the address it uses to join its parent.
//!
//! ## Mesh and local carriers
//!
//! The **mesh** carrier is the one the node uses to join its parent and the
//! one it advertises. Children can use that same socket. Relay 2 joins
//! Relay 1 on Relay 1's UDP socket, and Carol can serve her own UDP children
//! on the socket she uses to join Alice.
//!
//! A **local** carrier serves children that use a different kind of socket.
//! Relay 2 opens a local vsock carrier for its guests. Alice opens a local
//! UDP carrier for Carol. Each node has at most one carrier of each kind.
//! [`DatagramSocketSet`] picks a socket by the destination address's scheme.
//!
//! ## Why the mesh carrier comes first
//!
//! When Relay 2 joins, it gives Relay 1 one address to send traffic back to.
//! Relay 1 uses that address for traffic headed to Relay 2 or through Relay 2
//! to Bob. It needs Relay 2's UDP address because that's how the two hosts
//! reach each other.
//!
//! By default, [`NodeConfig::new`](crate::NodeConfig::new) advertises the
//! carrier's `local_addr`. A [`DatagramSocketSet`] returns its first socket's
//! address, so Relay 2 puts UDP first.
//!
//! ## vsock is a guest-host edge
//!
//! Alice uses [`VmCarriers::VsockToHost`] to open the connection to Relay 1.
//! She dials `vsock:native:2:5001`, where CID 2 ([`VMADDR_CID_HOST`]) names
//! the host. She advertises `vsock:node:<pid>`, so Relay 1 can send back over
//! the connection she opened. If it drops, Alice has to dial again.
//!
//! A host opens a listener for each VM it serves. A Relay serving VMs A and B
//! supplies two [`GuestListeners`] addresses, `vsock:unix:<run>/a/v.sock_5001`
//! and `vsock:unix:<run>/b/v.sock_5001`. [`HostDialAddr`] accepts native
//! addresses at CID 2 and Unix stream addresses for the one-host tests.
//! Hybrid addresses describe a host dialing a guest, so they fail this
//! check. That keeps hosts above guests in the namespace, where each parent
//! routes traffic for the nodes below it.
//!
//! ## The target tree
//!
//! Each host is shown with its guests. The last column gives the parent.
//!
//! ```text
//! Relay 1          Udp with guest listeners    root
//! ├── Alice        VsockToHost with local UDP  Relay 1 over vsock
//! │   └── Carol    Udp                        Alice over loopback UDP
//! Relay 2          Udp with guest listeners    Relay 1 over UDP
//! └── Bob          VsockToHost                Relay 2 over vsock
//! ```
//!
//! The one-Relay demo uses [`VmCarriers::LocalOnlyHost`], a root with only its
//! guest listeners. A swarm uses many Relays joined over UDP, each with its
//! own VMs. This deployment assumes a single level of Firecracker VMs.
//!
//! ## What can't be written
//!
//! - No carrier: every variant has one.
//! - A local carrier with no mesh carrier: only [`VmCarriers::LocalOnlyHost`]
//!   has no mesh carrier, and its one carrier serves its VMs.
//! - Two carriers of one kind: each variant has one field per kind.
//! - A parent reached over a local carrier: each variant's parent has its
//!   mesh carrier's address type, and `LocalOnlyHost` has no parent.
//! - A node that both dials its host and listens for VMs: `VsockToHost` has
//!   no `guests` field.
//! - A host listening nowhere: [`GuestListeners`] is never empty.
//! - A guest's parent anywhere but its host: [`HostDialAddr`] accepts only
//!   CID 2 and the `vsock:unix:` stand-in.
//! - A parent PID that can't be a parent: [`Parent::try_new`] rejects the
//!   link-local PID.
//!
//! ## Invariants (CAR-*)
//!
//! The `CAR-*` IDs in the code and tests refer to these rules.
//!
//! - **CAR-1 (vsock edge).** Each vsock connection in this deployment goes
//!   between a guest and its host. `VsockToHost` can dial its host and has no
//!   guest listeners. A host using vsock has at least one [`GuestListeners`]
//!   address. [`HostDialAddr`] checks the guest's dial address.
//! - **CAR-2 (shapes).** Each variant has at least one carrier, at most one
//!   of each kind, and at most one mesh carrier. `LocalOnlyHost` is the only
//!   variant with a local carrier and no mesh carrier.
//! - **CAR-3 (parent).** Each variant with a parent field uses the mesh
//!   carrier's address type. [`Parent::try_new`] rejects the reserved
//!   link-local PID. [`VmCarriers::parent_config`] sets the PID the parent
//!   must authenticate as.
//! - **CAR-4 (advertised address).** [`VmCarriers::bind_socket`] puts the
//!   mesh carrier first, so the node advertises its address. `LocalOnlyHost`
//!   advertises its vsock name, `vsock:node:<pid>`. When both carriers report
//!   bound addresses, the mesh carrier's addresses come first.
//! - **CAR-5 (routed UDP).** [`VmCarriers::bind_transport`] uses routed UDP
//!   for `Udp { guests: None, .. }`. The transport forwards packets to
//!   children using the destination PID, where a direct one would answer
//!   them itself.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use chrysalis_core::Pid;
use chrysalis_core::PidPrefix;
use chrysalis_nameserver::NamespaceConfig;
use chrysalis_nameserver::ParentEndpoint;
use chrysalis_transport::DatagramAddr;
use chrysalis_transport::DatagramSocket;
use chrysalis_transport::DatagramSocketSet;
use chrysalis_transport::QuicIdentity;
use chrysalis_transport::UdpDatagramAddr;
use chrysalis_transport::UdpEndpointBind;
use chrysalis_transport::UdpSocket;
use chrysalis_transport::VMADDR_CID_HOST;
use chrysalis_transport::VsockDatagramAddr;
use chrysalis_transport::VsockDatagramSocket;
use chrysalis_transport::VsockDialAddr;
use chrysalis_transport::VsockListenAddr;
use chrysalis_transport::VsockNodeName;

use crate::TransportConfig;

/// The sockets a node binds in a VM deployment.
///
/// The variant tells you how the node reaches its parent. The same carrier
/// supplies its advertised address. A local-only host serves its guests
/// as the root. Each node has at most one carrier of each kind (CAR-2).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VmCarriers {
    /// Reaches the mesh over UDP and can listen for VMs over vsock.
    Udp {
        /// The local IP and port to bind for the mesh.
        mesh: UdpEndpointBind,
        /// The vsock addresses this host listens on for its guests.
        guests: Option<GuestListeners>,
        /// The parent, reached over UDP, unless this node is a root.
        parent: Option<Parent<UdpDatagramAddr>>,
    },
    /// A guest node that dials its host over vsock and can serve children over
    /// UDP inside the VM (CAR-1).
    VsockToHost {
        /// The UDP bind for children inside this VM.
        udp: Option<UdpEndpointBind>,
        /// Its parent, the host.
        parent: Option<Parent<HostDialAddr>>,
    },
    /// A namespace root that serves only its own VMs.
    LocalOnlyHost {
        /// The vsock addresses this host listens on for its guests.
        guests: GuestListeners,
    },
}

impl VmCarriers {
    /// Returns the address to dial and the PID the parent must authenticate
    /// as (CAR-3). Returns `None` for a root.
    pub fn parent_config(&self) -> Option<NamespaceConfig> {
        let (pid, address) = match self {
            Self::Udp {
                parent: Some(parent),
                ..
            } => (parent.pid, DatagramAddr::from(parent.address)),
            Self::VsockToHost {
                parent: Some(parent),
                ..
            } => (
                parent.pid,
                DatagramAddr::from(&VsockDatagramAddr::Dial(parent.address.0.clone())),
            ),
            _ => return None,
        };
        // Parent construction ruled out the reserved PID. The list below
        // contains the one endpoint the node will dial.
        Some(
            NamespaceConfig::try_new(pid, vec![ParentEndpoint::new(address)])
                .expect("Parent::try_new rejected the link-local PID, and there is one endpoint"),
        )
    }

    /// Opens the node's sockets and reports the addresses it bound.
    ///
    /// With two carriers, the mesh socket comes first in the set so the node
    /// advertises its address. If both carriers report addresses, the mesh
    /// addresses come first in the list (CAR-4). Vsock sockets take their name
    /// from `pid`'s prefix. A guest reports no vsock listen address.
    ///
    /// Use this method to wrap the socket before giving it to the node,
    /// for example to record traffic. For a node with one UDP carrier,
    /// [`Self::bind_transport`] builds the routed UDP transport.
    ///
    /// Call this inside a Tokio runtime: a vsock socket starts tasks on it.
    ///
    /// # Errors
    ///
    /// Returns an error if a socket can't bind and releases any socket it
    /// already opened.
    pub async fn bind_socket(
        &self,
        pid: Pid,
    ) -> io::Result<(Arc<dyn DatagramSocket>, Vec<BoundAddr>)> {
        match self {
            Self::Udp {
                mesh, guests: None, ..
            } => bind_udp(*mesh).await,
            Self::Udp {
                mesh,
                guests: Some(guests),
                ..
            } => join(bind_udp(*mesh).await?, bind_vsock(pid, &guests.0)?),
            Self::VsockToHost { udp: None, .. } => bind_vsock(pid, &[]),
            Self::VsockToHost { udp: Some(udp), .. } => {
                join(bind_vsock(pid, &[])?, bind_udp(*udp).await?)
            }
            Self::LocalOnlyHost { guests } => bind_vsock(pid, &guests.0),
        }
    }

    /// Returns a transport ready to give to the node, along with the
    /// addresses it bound. The mesh carrier's reported addresses come first.
    ///
    /// A node with only a UDP carrier uses the routed UDP transport to
    /// forward traffic to its children (CAR-5). The other configurations use
    /// the socket from [`Self::bind_socket`].
    ///
    /// # Errors
    ///
    /// Returns an error if a carrier can't bind or its bound address can't be
    /// read.
    pub async fn bind_transport(
        &self,
        identity: QuicIdentity,
    ) -> io::Result<(TransportConfig, Vec<BoundAddr>)> {
        if let Self::Udp {
            mesh, guests: None, ..
        } = self
        {
            // CAR-5: a routed transport forwards PID-routed packets for the
            // node's children; a direct one would answer them itself. It takes
            // a standard UDP socket, and binding a numeric address here needs
            // no DNS lookup.
            let socket = std::net::UdpSocket::bind(mesh.socket_addr())?;
            let address = endpoint(socket.local_addr()?)?;
            let transport = TransportConfig::routed_udp(socket, None, identity)?;
            return Ok((transport, vec![BoundAddr::Udp(address)]));
        }
        let (socket, addresses) = self.bind_socket(identity.pid()).await?;
        Ok((TransportConfig::new(socket, identity), addresses))
    }
}

/// A socket and the addresses its caller can share with peers.
type Bound = (Arc<dyn DatagramSocket>, Vec<BoundAddr>);

/// Puts the mesh socket and its reported addresses first (CAR-4).
fn join((mesh, mut addresses): Bound, (local, local_addresses): Bound) -> io::Result<Bound> {
    addresses.extend(local_addresses);
    let set = DatagramSocketSet::new(mesh, vec![local])?;
    Ok((Arc::new(set), addresses))
}

/// Binds a UDP carrier and reports the address it bound.
async fn bind_udp(bind: UdpEndpointBind) -> io::Result<Bound> {
    let socket = UdpSocket::bind(bind.socket_addr()).await?;
    let address = endpoint(socket.address())?;
    Ok((Arc::new(socket), vec![BoundAddr::Udp(address)]))
}

/// Names the vsock socket from `pid`'s prefix and reports the listener
/// addresses. A dialing guest supplies an empty list.
fn bind_vsock(pid: Pid, listen: &[VsockListenAddr]) -> io::Result<Bound> {
    let name = VsockNodeName::try_from(PidPrefix::from(pid).to_string())
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let socket = VsockDatagramSocket::bind(name, listen)?;
    let addresses = listen.iter().cloned().map(BoundAddr::Vsock).collect();
    Ok((Arc::new(socket), addresses))
}

/// Turns the socket's bound address into a UDP address peers can send to.
///
/// The bind request supplied a specific IP and the socket has a nonzero
/// port, so its address meets [`UdpDatagramAddr`]'s requirements.
fn endpoint(bound: SocketAddr) -> io::Result<UdpDatagramAddr> {
    UdpDatagramAddr::try_from(bound)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Where to contact a parent and which PID it must authenticate as.
///
/// [`Self::try_new`] checks the PID when the parent is configured (CAR-3).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parent<A> {
    pid: Pid,
    address: A,
}

impl<A> Parent<A> {
    /// Uses `address` to reach the parent and requires it to prove `pid`.
    ///
    /// # Errors
    ///
    /// Returns [`ParentError::LinkLocalPid`] for the reserved
    /// [`Pid::LINK_LOCAL`].
    pub fn try_new(pid: Pid, address: A) -> Result<Self, ParentError> {
        if pid.is_link_local() {
            return Err(ParentError::LinkLocalPid);
        }
        Ok(Self { pid, address })
    }
}

/// Why a configured parent PID was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ParentError {
    /// The configured PID is reserved for link-local traffic.
    #[error("reserved link-local parent PID")]
    LinkLocalPid,
}

/// One or more vsock addresses a host listens on for its guests (CAR-1).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GuestListeners(Vec<VsockListenAddr>);

impl TryFrom<Vec<VsockListenAddr>> for GuestListeners {
    /// The list was empty.
    type Error = GuestListenersError;

    /// Accepts one or more listen addresses.
    ///
    /// # Errors
    ///
    /// Returns [`GuestListenersError::Empty`] for an empty list.
    fn try_from(listen: Vec<VsockListenAddr>) -> Result<Self, Self::Error> {
        if listen.is_empty() {
            return Err(GuestListenersError::Empty);
        }
        Ok(Self(listen))
    }
}

/// Why the host's guest listener configuration was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GuestListenersError {
    /// The host was given an empty list of listen addresses.
    #[error("a host listens for its VMs on at least one vsock address")]
    Empty,
}

/// The address a guest dials to reach its host over vsock.
///
/// In a VM the address is `vsock:native:2:<port>`, where CID 2 names the
/// host. The one-host tests use `vsock:unix:<path>`. This type's only
/// constructor, `TryFrom<VsockDialAddr>`, checks that direction (CAR-1).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostDialAddr(VsockDialAddr);

impl TryFrom<VsockDialAddr> for HostDialAddr {
    /// The rejected address.
    type Error = HostDialAddrError;

    /// Accepts a native address at the host's CID, or a Unix-stream address.
    ///
    /// # Errors
    ///
    /// Returns [`HostDialAddrError::HostDialsGuest`] for a `vsock:hybrid:`
    /// address and [`HostDialAddrError::NotTheHost`] for a native address at
    /// another CID.
    fn try_from(address: VsockDialAddr) -> Result<Self, Self::Error> {
        match &address {
            VsockDialAddr::Hybrid { .. } => Err(HostDialAddrError::HostDialsGuest { address }),
            VsockDialAddr::Native { cid, .. } if cid.get() != VMADDR_CID_HOST => {
                Err(HostDialAddrError::NotTheHost { address })
            }
            VsockDialAddr::Native { .. } | VsockDialAddr::UnixStream(_) => Ok(Self(address)),
        }
    }
}

/// Why a vsock dial address was rejected as a guest's parent address.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum HostDialAddrError {
    /// A `vsock:hybrid:` address, which a host uses to dial a guest.
    #[error("{address} is how a host dials a guest; a node's vsock parent is its host")]
    HostDialsGuest {
        /// The rejected address.
        address: VsockDialAddr,
    },
    /// A native address at a CID other than the host's.
    #[error("{address} is not the host, CID 2; a node's vsock parent is its host")]
    NotTheHost {
        /// The rejected address.
        address: VsockDialAddr,
    },
}

/// A bound address the caller can share with peers.
#[derive(Clone, Debug, Eq, PartialEq, derive_more::Display)]
pub enum BoundAddr {
    /// The address a UDP carrier bound.
    #[display("{_0}")]
    Udp(UdpDatagramAddr),
    /// A vsock listen address.
    #[display("{_0}")]
    Vsock(VsockListenAddr),
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use chrysalis_nameserver::ParentIdentity;
    use chrysalis_transport::UnixSocketPath;

    use super::*;
    use crate::node::tests::test_node_identities;

    // ── CAR invariant coverage ──
    // CAR-1: guest_listeners_are_never_empty, a_guests_vsock_parent_is_its_host
    // CAR-2: each_shape_binds_with_the_mesh_carrier_first
    // CAR-3: a_parent_can_be_a_parent_and_is_pinned
    // CAR-4: each_shape_binds_with_the_mesh_carrier_first
    // CAR-5: a_lone_udp_mesh_carrier_binds_the_routed_transport

    fn udp() -> UdpEndpointBind {
        "127.0.0.1:0".parse().expect("parse UDP bind")
    }

    fn guests(path: &Path) -> GuestListeners {
        GuestListeners::try_from(vec![VsockListenAddr::UnixStream(
            UnixSocketPath::try_from(path).expect("socket path"),
        )])
        .expect("one listener")
    }

    /// A new directory under a fixed absolute base, so its socket paths fit
    /// `sun_path` whatever `TMPDIR` is. It is removed when the test returns
    /// or unwinds.
    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            loop {
                let id = NEXT.fetch_add(1, Ordering::Relaxed);
                let path = PathBuf::from(format!(
                    "/tmp/chrysalis-vm-{name}-{}-{id}",
                    std::process::id()
                ));
                match std::fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => panic!("create {}: {error}", path.display()),
                }
            }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn host_dial(text: &str) -> HostDialAddr {
        HostDialAddr::try_from(text.parse::<VsockDialAddr>().expect("parse dial address"))
            .expect("a guest dials its host")
    }

    // CAR-1: a host listens on at least one address.
    #[test]
    fn guest_listeners_are_never_empty() {
        assert_eq!(
            GuestListeners::try_from(Vec::new()),
            Err(GuestListenersError::Empty)
        );
        let listeners = guests(Path::new("/tmp/chrysalis-vm-carriers/v.sock_5001"));
        assert_eq!(listeners.0.len(), 1);
    }

    // CAR-1: a guest's vsock parent is its host, at CID 2 or the Unix stand-in.
    #[test]
    fn a_guests_vsock_parent_is_its_host() {
        for text in ["vsock:native:2:5001", "vsock:unix:/tmp/chrysalis/r"] {
            let dial = text.parse::<VsockDialAddr>().expect("parse dial address");
            assert_eq!(HostDialAddr::try_from(dial.clone()), Ok(HostDialAddr(dial)));
        }
        let hybrid = "vsock:hybrid:5000:/tmp/chrysalis/v.sock"
            .parse::<VsockDialAddr>()
            .expect("parse hybrid address");
        let error = HostDialAddr::try_from(hybrid.clone()).expect_err("hybrid is never a parent");
        assert_eq!(
            error,
            HostDialAddrError::HostDialsGuest {
                address: hybrid.clone()
            }
        );
        assert!(
            error.to_string().contains("how a host dials a guest"),
            "{error}"
        );
        assert!(error.to_string().contains(&hybrid.to_string()), "{error}");

        let sibling = "vsock:native:3:5000"
            .parse::<VsockDialAddr>()
            .expect("parse native address");
        let error = HostDialAddr::try_from(sibling.clone()).expect_err("CID 3 is not the host");
        assert_eq!(
            error,
            HostDialAddrError::NotTheHost {
                address: sibling.clone()
            }
        );
        assert!(error.to_string().contains("is not the host"), "{error}");
        assert!(error.to_string().contains(&sibling.to_string()), "{error}");
    }

    // CAR-3: reject the reserved PID and pin each parent to its configured
    // PID and address over the mesh carrier.
    #[test]
    fn a_parent_can_be_a_parent_and_is_pinned() {
        let pid = Pid::from_bytes([0xab; 16]);
        let udp_parent = "udp://127.0.0.1:5001"
            .parse::<UdpDatagramAddr>()
            .expect("parse UDP parent");
        assert_eq!(
            Parent::try_new(Pid::LINK_LOCAL, udp_parent),
            Err(ParentError::LinkLocalPid)
        );

        let relay = VmCarriers::Udp {
            mesh: udp(),
            guests: None,
            parent: Some(Parent::try_new(pid, udp_parent).expect("a parent")),
        };
        let guest = VmCarriers::VsockToHost {
            udp: None,
            parent: Some(Parent::try_new(pid, host_dial("vsock:native:2:5001")).expect("a parent")),
        };
        for (carriers, expected) in [
            (&relay, DatagramAddr::from(udp_parent)),
            (
                &guest,
                DatagramAddr::from(&VsockDatagramAddr::Dial(
                    "vsock:native:2:5001".parse().expect("parse dial address"),
                )),
            ),
        ] {
            let config = carriers.parent_config().expect("a child has a parent");
            assert_eq!(config.identity(), ParentIdentity::Pinned(pid));
            let endpoints = config
                .endpoints()
                .iter()
                .map(|endpoint| endpoint.address().clone())
                .collect::<Vec<_>>();
            assert_eq!(endpoints, vec![expected]);
        }

        let root = VmCarriers::Udp {
            mesh: udp(),
            guests: None,
            parent: None,
        };
        assert!(root.parent_config().is_none());
        let local_only = VmCarriers::LocalOnlyHost {
            guests: guests(Path::new("/tmp/chrysalis-vm-carriers/v.sock_5001")),
        };
        assert!(local_only.parent_config().is_none());
    }

    // CAR-2, CAR-4: each of the five shapes binds; the mesh carrier's
    // addresses come first and the node advertises the mesh carrier's address,
    // or for `LocalOnlyHost` its vsock socket's `vsock:node:<pid>`.
    #[tokio::test]
    async fn each_shape_binds_with_the_mesh_carrier_first() {
        let dir = TestDir::new("bind");
        let pid = Pid::from_bytes([0xcd; 16]);
        let node_addr = DatagramAddr::from(&VsockDatagramAddr::Node(
            VsockNodeName::try_from(PidPrefix::from(pid).to_string()).expect("vsock name"),
        ));

        // Carol: UDP alone reports and advertises its bound address.
        let (socket, addresses) = VmCarriers::Udp {
            mesh: udp(),
            guests: None,
            parent: None,
        }
        .bind_socket(pid)
        .await
        .expect("bind a UDP node");
        let [BoundAddr::Udp(address)] = addresses.as_slice() else {
            panic!("a UDP node reports its bound address: {addresses:?}");
        };
        assert_ne!(address.socket_addr().port(), 0, "the system chose a port");
        assert_eq!(socket.local_addr(), &DatagramAddr::from(*address));
        socket.shutdown();
        socket.join().await;

        // Bob: a guest's lone vsock carrier reports nothing and advertises its
        // name.
        let (socket, addresses) = VmCarriers::VsockToHost {
            udp: None,
            parent: None,
        }
        .bind_socket(pid)
        .await
        .expect("bind a guest's top node");
        assert_eq!(addresses, Vec::new());
        assert_eq!(socket.local_addr(), &node_addr);
        socket.shutdown();
        socket.join().await;

        // Alice: reports only her UDP address but advertises her vsock name,
        // the mesh carrier's.
        let (socket, addresses) = VmCarriers::VsockToHost {
            udp: Some(udp()),
            parent: None,
        }
        .bind_socket(pid)
        .await
        .expect("bind a guest's top node with children");
        assert!(
            matches!(addresses.as_slice(), [BoundAddr::Udp(_)]),
            "{addresses:?}"
        );
        assert_eq!(socket.local_addr(), &node_addr);
        socket.shutdown();
        socket.join().await;

        // A Relay with VMs reports its UDP address first and advertises it.
        let listeners = guests(&dir.0.join("relay.sock"));
        let (socket, addresses) = VmCarriers::Udp {
            mesh: udp(),
            guests: Some(listeners.clone()),
            parent: None,
        }
        .bind_socket(pid)
        .await
        .expect("bind a Relay with VMs");
        let [BoundAddr::Udp(address), BoundAddr::Vsock(listener)] = addresses.as_slice() else {
            panic!("a Relay reports its UDP address, then its listener: {addresses:?}");
        };
        assert_eq!(listener, &listeners.0[0]);
        assert_eq!(socket.local_addr(), &DatagramAddr::from(*address));
        socket.shutdown();
        socket.join().await;

        // A local-only host reports its listener and advertises its vsock
        // name.
        let listeners = guests(&dir.0.join("root.sock"));
        let (socket, addresses) = VmCarriers::LocalOnlyHost {
            guests: listeners.clone(),
        }
        .bind_socket(pid)
        .await
        .expect("bind a local-only host");
        assert_eq!(addresses, vec![BoundAddr::Vsock(listeners.0[0].clone())]);
        assert_eq!(socket.local_addr(), &node_addr);
        socket.shutdown();
        socket.join().await;
    }

    // CAR-5: a lone UDP mesh carrier gets the routed UDP transport, checked at
    // the transport-config boundary, since the generic carrier transport would
    // also pass the bindings' UDP behaviour tests. Another shape uses its
    // socket.
    #[tokio::test]
    async fn a_lone_udp_mesh_carrier_binds_the_routed_transport() {
        let mut identities = test_node_identities(2).into_iter();
        let (routed, addresses) = VmCarriers::Udp {
            mesh: udp(),
            guests: None,
            parent: None,
        }
        .bind_transport(identities.next().expect("first identity"))
        .await
        .expect("bind a UDP node's transport");
        assert!(routed.is_routed_udp(), "a lone UDP mesh carrier is routed");
        assert!(
            matches!(addresses.as_slice(), [BoundAddr::Udp(_)]),
            "{addresses:?}"
        );

        let (carrier, addresses) = VmCarriers::VsockToHost {
            udp: None,
            parent: None,
        }
        .bind_transport(identities.next().expect("second identity"))
        .await
        .expect("bind a guest's transport");
        assert!(!carrier.is_routed_udp(), "a guest uses its socket");
        assert_eq!(addresses, Vec::new());
    }
}
