/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Separate-process implementations of Alice, Relay, and Bob.
//!
//! `main.rs` parses one role command and calls into this module. The roles form
//! the same namespace tree as the in-process walkthrough:
//!
//! ```text
//! Relay (root)
//! ├── Alice
//! └── Bob
//! ```
//!
//! With `--udp`, a Relay also has a UDP side, and a second Relay can join the
//! first over it, Alice under one and Bob under the other.
//!
//! Alice sends the postcard and numbered streams. Bob receives and answers
//! them. Relay is their routing hop and the namespace root: it maintains the
//! parent/child links and forwards encrypted carrier datagrams without
//! terminating Alice and Bob's end-to-end QUIC connection.
//!
//! Each process loads its own certificate and private key, then names its
//! carrier `node:<its certificate-derived PID>`. Alice and Bob each open a
//! parent link to Relay, which publishes their PIDs in Relay's namespace. Alice
//! waits until she can resolve Bob's PID through Relay, which gives Relay as
//! the next hop, and opens an authenticated application stream whose QUIC peer
//! is Bob rather than Relay.
//!
//! Alice exits after the postcard and 32 numbered echo streams complete. Relay
//! and Bob keep serving until their stop future completes; they then stop their
//! node, wait for its background work, and return a report. `main.rs` prints
//! Bob's and turns it into his process exit status.

use std::fs::OpenOptions;
use std::future::Future;
use std::io;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::time::Duration;

use chrysalis::DatagramAddr;
use chrysalis::HostDialAddr;
use chrysalis::IncomingStream;
use chrysalis::Node;
use chrysalis::NodeConfig;
use chrysalis::Parent;
use chrysalis::Pid;
use chrysalis::QuicIdentity;
use chrysalis::Resolution;
use chrysalis::ResolveConsistency;
use chrysalis::TransportConfig;
use chrysalis::VmCarriers;
use tokio::io::AsyncWriteExt as _;

use super::ACKNOWLEDGEMENT;
use super::POSTCARD;
use super::STREAM_COUNT;
use super::identity;
use super::read_bounded;

/// Maximum time Alice waits until she can resolve Bob through Relay.
///
/// This includes parent-link retries and, in the VM run, guest startup.
const PEER_WAIT: Duration = Duration::from_secs(120);

/// Maximum time Alice waits for the completed exchange to appear in connection
/// statistics, which are published periodically.
const POOL_WAIT: Duration = Duration::from_secs(5);

/// Delay between resolution attempts while waiting for a peer publication.
const NAMESPACE_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Delay between checks for the transport's periodically published statistics.
const CONNECTION_STATS_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Result returned after Alice completes the exchange and stops her node.
///
/// The command needs only success or failure. The in-process role test also
/// checks the advertised address to prove the carrier was named from Alice's
/// certificate-derived PID.
#[derive(Debug)]
pub(crate) struct AliceReport {
    /// Alice's advertised `node:<pid>` carrier address.
    pub(crate) advertised: DatagramAddr,
}

/// Relay's advertised address, reported after it has stopped.
#[derive(Debug)]
pub(crate) struct RelayReport {
    /// Relay's advertised carrier address: its UDP address with a UDP side,
    /// otherwise `node:<pid>`.
    pub(crate) advertised: DatagramAddr,
}

/// Bob's stream results after he has stopped serving and shut down his node.
#[derive(Debug)]
pub(crate) struct BobReport {
    /// Bob's advertised `node:<pid>` carrier address.
    pub(crate) advertised: DatagramAddr,

    /// Number of completed application streams: one postcard and the echoes.
    pub(crate) served: usize,

    /// Whether every accepted stream authenticated Alice as its source.
    pub(crate) all_from_alice: bool,
}

/// Role name and certificate-derived PID for one generated identity bundle.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NamedIdentity {
    /// Stable command-line role name: `alice`, `relay`, `relay2`, or `bob`.
    pub(crate) name: &'static str,

    /// PID derived from the role's generated leaf certificate.
    pub(crate) pid: Pid,
}

/// The roles `identities` writes bundles for with one Relay, in output order.
pub(crate) const ONE_RELAY_ROLES: [&str; 3] = ["alice", "relay", "bob"];

/// The roles `identities --relays 2` writes bundles for, in output order: the
/// Python program's order, so the harness reads both alike.
pub(crate) const TWO_RELAY_ROLES: [&str; 4] = ["alice", "relay", "relay2", "bob"];

/// Creates one identity-bundle file for each role in `names`.
///
/// All the certificates are signed by one fresh test CA, so the roles trust
/// one another. Each file is created privately and is never overwritten. The
/// `identities` prints each returned value as `<role> <pid>`. Those PIDs become
/// Alice's `--parent-pid` and `--bob-pid`, and Bob's `--parent-pid` and
/// `--alice-pid` arguments.
pub(crate) fn write_identities<const N: usize>(
    out: &Path,
    names: [&'static str; N],
) -> io::Result<Vec<NamedIdentity>> {
    // The caller supplies the run's identity directory. Reusing an existing
    // directory is safe because each bundle file below uses `create_new`.
    std::fs::create_dir_all(out)?;
    // Generate all bundles together so they share the same test CA.
    let bundles = identity::mutually_trusted_bundles::<N>();
    names
        .into_iter()
        .zip(bundles)
        .map(|(name, bundle)| {
            let path = out.join(format!("{name}.pem"));
            // Set mode 0600 as part of file creation, before any private-key
            // bytes exist. `create_new` also refuses files and symlinks already
            // present at this path.
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)?;
            file.write_all(bundle.pem.as_bytes())?;
            Ok(NamedIdentity {
                name,
                pid: bundle.pid,
            })
        })
        .collect()
}

/// Creates Alice's or Bob's Chrysalis node as Relay's child.
///
/// The node has no listener, so it is outbound-only at the carrier layer, and
/// it starts a retrying parent connection to `parent`. The returned address is
/// the `node:<pid>` address the carrier advertises to peers.
async fn create_node(
    identity: QuicIdentity,
    parent: Parent<HostDialAddr>,
) -> io::Result<(Node, DatagramAddr)> {
    // A guest's top node dials its host over vsock and listens for nothing, so
    // neither Alice nor Bob can accept a new connection; each can still open a
    // bidirectional parent connection to Relay and send and receive datagrams
    // over it. The carrier announces `node:<pid>` on every connection it
    // opens. Naming it from the same certificate-derived PID that the
    // Chrysalis node uses keeps carrier replies and authenticated process
    // identity aligned.
    let carriers = VmCarriers::VsockToHost {
        udp: None,
        parent: Some(parent),
    };
    let (socket, _) = carriers.bind_socket(identity.pid()).await?;
    // Retain the logical address for reports before the socket moves into Node.
    let advertised = socket.local_addr().clone();
    // Pin the parent to its certificate-derived PID and associate that identity
    // with one path, its vsock address in the nameserver's carrier-neutral
    // form. One ParentEndpoint is one possible path for both control traffic
    // and application traffic to the parent; the API accepts several fallback
    // paths, and this example supplies one. This also installs the
    // nameserver's default retry policy.
    let parent_namespace = carriers
        .parent_config()
        .expect("a guest given a parent has a parent configuration");
    // TransportConfig pairs the datagram carrier with this role's mutual-TLS
    // identity. The parent policy makes the node a child: Node::create uses it
    // to start the manager that repeatedly connects and authenticates the
    // parent, then exchanges namespace updates over that link.
    let config =
        NodeConfig::new(TransportConfig::new(socket, identity)).with_parent(parent_namespace);
    // Node::create starts the transport and namespace background tasks, and
    // ParentLinkManager: that task retries the configured paths, authenticates
    // the pinned parent PID, publishes this node upward, receives namespace
    // updates, and reconnects after failure. Node::create returns before the
    // parent connection has necessarily succeeded.
    Ok((Node::create(config).map_err(io::Error::other)?, advertised))
}

/// Waits until `node` can resolve `pid`.
///
/// A child publishes itself through its parent link asynchronously. For
/// example, Bob first reaches Relay, and only then can Alice resolve him
/// through Relay. `Node::create` returning therefore does not mean Alice can
/// resolve Bob yet. This polls the resolution until it finds `pid` or `timeout`
/// expires.
///
/// # Errors
///
/// Returns [`io::ErrorKind::TimedOut`] when `pid` does not become resolvable
/// in time, or the resolution error if the node's parent link closes.
async fn wait_until_visible(node: &Node, pid: Pid, timeout: Duration) -> io::Result<()> {
    tokio::time::timeout(timeout, async {
        // Bob is in Relay's directory, not Alice's, so Alice resolves him through
        // her parent link. A not-found answer is cached briefly, which delays
        // the first success by up to that lifetime.
        while !matches!(
            node.resolve(pid, ResolveConsistency::Cached)
                .await
                .map_err(io::Error::other)?,
            Resolution::Found { .. }
        ) {
            // Sleep between checks so waiting does not spin on the runtime.
            tokio::time::sleep(NAMESPACE_POLL_INTERVAL).await;
        }
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer did not become visible"))?
}

/// Waits until the transport's latest statistics include a connection to `pid`.
///
/// QUIC keeps a connection to each peer so later streams can reuse it. After
/// Alice's 32 echo streams finish, this check confirms that her transport still
/// has a reusable connection to Bob. The statistics are refreshed periodically,
/// so the connection may appear shortly after the streams complete.
///
/// # Errors
///
/// Returns [`io::ErrorKind::TimedOut`] when no connection snapshot appears
/// within [`POOL_WAIT`].
async fn wait_until_pooled(node: &Node, pid: Pid) -> io::Result<()> {
    tokio::time::timeout(POOL_WAIT, async {
        while node.transport().connection_stats(pid).is_none() {
            // Sleep between snapshots so waiting does not spin on the runtime.
            tokio::time::sleep(CONNECTION_STATS_POLL_INTERVAL).await;
        }
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connection was not pooled"))
}

/// Runs Alice, Relay's child, through the complete application exchange with
/// Bob.
///
/// Alice connects to Relay through `parent`, requiring Relay's PID, waits
/// until she can resolve Bob through Relay, sends the postcard, opens 32
/// numbered streams, and verifies that Bob echoes each number. Alice always
/// stops her node and waits for its background work before returning.
pub(crate) async fn run_alice(
    identity: QuicIdentity,
    parent: Parent<HostDialAddr>,
    bob: Pid,
) -> io::Result<AliceReport> {
    let (node, advertised) = create_node(identity, parent).await?;
    // Keep the result instead of returning immediately, so cleanup below runs
    // after both success and failure. Propagate the saved error only afterward.
    let result = alice_exchange(&node, bob).await;
    // Cleanup is unconditional: a failed postcard, stream, or pool check still
    // stops every task Alice started.
    node.shutdown();
    node.join().await;
    result?;
    Ok(AliceReport { advertised })
}

/// Waits for Bob, completes both application exchanges, and checks connection
/// reuse.
async fn alice_exchange(node: &Node, bob: Pid) -> io::Result<()> {
    // Bob publishes his PID to Relay, and Alice resolves it through Relay.
    wait_until_visible(node, bob, PEER_WAIT).await?;
    exchange_postcard(node, bob).await?;
    exchange_numbered_streams(node, bob).await?;
    wait_until_pooled(node, bob).await
}

/// Exchanges one postcard and acknowledgement with authenticated peer Bob.
///
/// Alice opens one bidirectional stream to Bob's PID. Relay is only the route;
/// Bob is the QUIC peer reported by the end-to-end connection.
async fn exchange_postcard(node: &Node, bob: Pid) -> io::Result<()> {
    // Resolve Bob through Alice's cached namespace and open the application
    // stream along the resulting route through Relay.
    let mut stream = node
        .dial(bob, ResolveConsistency::Cached)
        .await
        .map_err(io::Error::other)?;
    // Send the complete application-defined postcard on Alice's half.
    stream.send_mut().write_all(POSTCARD).await?;
    // Finishing Alice's sending half lets Bob read the postcard to EOF while
    // keeping Bob's acknowledgement half open.
    stream.send_mut().finish().await.map_err(io::Error::other)?;
    // Read Bob's reverse half through EOF, rejecting an oversized response.
    let acknowledgement = read_bounded(stream.recv_mut(), ACKNOWLEDGEMENT.len()).await?;
    // The exact bytes are the application-level success response for this demo.
    if acknowledgement != ACKNOWLEDGEMENT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Bob returned the wrong acknowledgement",
        ));
    }
    Ok(())
}

/// Verifies that many independent streams can share Alice and Bob's connection.
///
/// Alice opens 32 streams, sends a different one-byte number on each, and keeps
/// every stream alive. She then checks that Bob echoes each number on the same
/// stream.
async fn exchange_numbered_streams(node: &Node, bob: Pid) -> io::Result<()> {
    // Retain each stream together with the byte expected back from Bob.
    let mut streams = Vec::with_capacity(STREAM_COUNT);
    for index in 0..STREAM_COUNT {
        // The example's stream identifier is one byte. Fail explicitly if
        // STREAM_COUNT is ever increased beyond that representation.
        let number = u8::try_from(index).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "stream number does not fit in u8",
            )
        })?;
        // Each dial opens another stream to Bob while reusing the live QUIC
        // connection selected through the namespace.
        let mut stream = node
            .dial(bob, ResolveConsistency::Cached)
            .await
            .map_err(io::Error::other)?;
        stream.send_mut().write_all(&[number]).await?;
        // Finish only Alice's sending half. Bob can still return the echo on
        // the reverse half of this stream.
        stream.send_mut().finish().await.map_err(io::Error::other)?;
        streams.push((number, stream));
    }
    // Match every response to the stream on which its number was sent; stream
    // arrival order at Bob does not affect this check.
    for (number, mut stream) in streams {
        let echo = read_bounded(stream.recv_mut(), 1).await?;
        // An empty, oversized, or different response identifies the stream in
        // the error to make a failed process run diagnosable.
        if echo != [number] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Bob returned {echo:?} for stream {number}"),
            ));
        }
    }
    Ok(())
}

/// A running Relay node.
///
/// [`Relay::start`] creates Relay's node and its listeners. [`Relay::serve`]
/// keeps this value alive until a stop signal, then shuts the node down and
/// returns [`RelayReport`].
pub(crate) struct Relay {
    /// Chrysalis node that maintains Relay's child links to Alice and Bob, its
    /// namespace, its link to its parent Relay when it has one, routing, and
    /// QUIC transport.
    node: Node,

    /// Relay's advertised address, captured before carrier ownership moved
    /// into the node: its UDP address with a UDP side, otherwise `node:<pid>`.
    advertised: DatagramAddr,

    /// The addresses Relay reports at startup, as the Python Relay prints
    /// them: its UDP address first when it has one, then its listen addresses.
    addresses: Vec<String>,
}

impl Relay {
    /// Creates Relay and binds its carriers: as the namespace root on its vsock
    /// listeners, or with a UDP mesh carrier, as the root or joined over UDP to
    /// the parent Relay that `carriers` names, if it names one.
    ///
    /// With a UDP mesh carrier, Relay's carrier is a set whose first socket is
    /// the UDP one, so the node advertises that socket's address and reaches
    /// its parent through it; the vsock listeners serve Alice or Bob beside it.
    /// Returning means Relay's node is running and its children can connect;
    /// with a parent, the retrying link to it has started but need not have
    /// connected. [`Self::serve`] owns the later serving and shutdown phase.
    pub(crate) async fn start(identity: QuicIdentity, carriers: VmCarriers) -> io::Result<Self> {
        // Bind every address where Alice or Bob may connect, and the UDP
        // socket first when Relay has one. The vsock socket is named from
        // Relay's certificate-derived PID.
        let (carrier, bound) = carriers.bind_socket(identity.pid()).await?;
        // The addresses Relay reports, its UDP address first when it has one,
        // then its listen addresses.
        let addresses = bound.iter().map(ToString::to_string).collect();
        // Save the advertised address for the report before moving the carrier
        // into Node.
        let advertised = carrier.local_addr().clone();
        let config = NodeConfig::new(TransportConfig::new(carrier, identity));
        // With no parent policy, Relay is the namespace root. With one, it is
        // that Relay's child, pinned to the parent's certificate-derived PID
        // and reached at its UDP address. Start its transport, namespace
        // service, and child listener.
        let config = match carriers.parent_config() {
            Some(parent) => config.with_parent(parent),
            None => config,
        };
        let node = Node::create(config).map_err(io::Error::other)?;
        Ok(Self {
            node,
            advertised,
            addresses,
        })
    }

    /// Returns the addresses Relay reports at startup: its UDP address first
    /// when it has one, then its listen addresses.
    pub(crate) fn addresses(&self) -> &[String] {
        &self.addresses
    }

    /// Forwards traffic until `stop` completes.
    ///
    /// After the stop signal, Relay shuts down, waits for its background work,
    /// and returns its report.
    pub(crate) async fn serve<F>(self, stop: F) -> io::Result<RelayReport>
    where
        F: Future<Output = ()> + Send,
    {
        let Self {
            node,
            advertised,
            addresses: _,
        } = self;
        stop.await;
        // Stop forwarding and wait for every node-owned task.
        node.shutdown();
        node.join().await;
        Ok(RelayReport { advertised })
    }
}

/// A running Bob node and the Alice identity expected on application streams.
///
/// [`Bob::start`] creates Bob and starts his parent link to Relay.
/// [`Bob::serve`] accepts and answers streams until a stop signal, then shuts
/// the node down and returns [`BobReport`].
pub(crate) struct Bob {
    /// Chrysalis node that maintains Bob's Relay parent link, namespace state,
    /// routing, and end-to-end QUIC streams.
    node: Node,

    /// Certificate-derived PID every accepted application stream must report
    /// as its authenticated source.
    alice: Pid,

    /// Bob's advertised `node:<pid>` address, captured before carrier ownership
    /// moved into the node.
    advertised: DatagramAddr,
}

/// Application exchange expected on Bob's next accepted stream.
#[derive(Clone, Copy, Debug)]
enum IncomingExchange {
    /// Alice's postcard followed by Bob's acknowledgement.
    Postcard,
    /// One numbered byte followed by Bob echoing that byte.
    NumberedEcho,
}

impl Bob {
    /// Creates Bob and starts his retrying parent link to Relay.
    ///
    /// Bob has no listening address: he opens the outbound parent connection
    /// to `parent` and later accepts Alice's end-to-end streams through that
    /// link. Returning does not require Relay to be listening yet.
    pub(crate) async fn start(
        identity: QuicIdentity,
        parent: Parent<HostDialAddr>,
        alice: Pid,
    ) -> io::Result<Self> {
        // `parent` pins Relay's authenticated PID to the address Bob dials.
        let (node, advertised) = create_node(identity, parent).await?;
        // Retain Alice's PID separately from the Relay parent policy: Relay is
        // the routing parent, while Alice is the authenticated application peer.
        Ok(Self {
            node,
            alice,
            advertised,
        })
    }

    /// Accepts and answers Alice's streams until `stop` completes.
    ///
    /// The first accepted stream carries the postcard; every later stream
    /// carries a one-byte number that Bob echoes. Bob records whether all
    /// streams authenticated Alice, then stops and waits for his node before
    /// returning the report.
    pub(crate) async fn serve<F>(self, stop: F) -> io::Result<BobReport>
    where
        F: Future<Output = ()> + Send,
    {
        let Self {
            node,
            alice,
            advertised,
        } = self;
        // `served == 0` distinguishes the postcard from the numbered streams.
        let mut served = 0;
        // Keep checking after a mismatch so the final report describes every
        // stream Bob served before shutdown.
        let mut all_from_alice = true;
        // Tests use a oneshot future; the CLI uses Ctrl-C or SIGTERM. Neither
        // future is required to implement Unpin.
        tokio::pin!(stop);
        // Save an application error instead of returning immediately so Bob's
        // node is always shut down and joined below.
        let result = loop {
            let exchange = if served == 0 {
                IncomingExchange::Postcard
            } else {
                IncomingExchange::NumberedEcho
            };
            tokio::select! {
                // Dropping `serve_one` may interrupt a stream in progress; node
                // shutdown below releases the remaining transport work.
                _ = &mut stop => break Ok(()),
                source = serve_one(&node, exchange) => {
                    match source {
                        Ok(source) => {
                            served += 1;
                            // IncomingStream::source is the PID authenticated by
                            // the end-to-end QUIC connection, not a claimed name.
                            all_from_alice &= source == alice;
                        }
                        Err(error) => break Err(error),
                    }
                }
            }
        };
        // Stop every Bob-owned task and wait for it before exposing the report
        // or propagating an application error.
        node.shutdown();
        node.join().await;
        result?;
        Ok(BobReport {
            advertised,
            served,
            all_from_alice,
        })
    }
}

/// Accepts one authenticated application stream and performs its exchange.
///
/// Returns the PID authenticated by the end-to-end QUIC connection so the
/// caller can verify that Alice opened every stream.
async fn serve_one(node: &Node, exchange: IncomingExchange) -> io::Result<Pid> {
    // Node::accept waits only for application streams addressed to Bob; parent
    // control traffic is handled by the node's link-local protocol.
    let mut incoming = node.accept().await.map_err(io::Error::other)?;
    // Capture the certificate-derived peer identity before borrowing the stream.
    let source = incoming.source();
    match exchange {
        IncomingExchange::Postcard => answer_postcard(&mut incoming).await?,
        IncomingExchange::NumberedEcho => echo_number(&mut incoming).await?,
    }
    // Finish Bob's sending half so Alice's bounded read reaches EOF. Bob has
    // already consumed Alice's sending half inside the selected exchange.
    incoming
        .stream_mut()
        .send_mut()
        .finish()
        .await
        .map_err(io::Error::other)?;
    Ok(source)
}

/// Reads and validates Alice's postcard, then writes Bob's acknowledgement.
async fn answer_postcard(incoming: &mut IncomingStream) -> io::Result<()> {
    let bytes = read_bounded(incoming.stream_mut().recv_mut(), POSTCARD.len()).await?;
    if bytes != POSTCARD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Alice sent the wrong postcard",
        ));
    }
    incoming
        .stream_mut()
        .send_mut()
        .write_all(ACKNOWLEDGEMENT)
        .await
}

/// Reads one numbered byte and writes the same byte back to Alice.
async fn echo_number(incoming: &mut IncomingStream) -> io::Result<()> {
    let bytes = read_bounded(incoming.stream_mut().recv_mut(), 1).await?;
    if bytes.len() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "numbered stream did not contain one byte",
        ));
    }
    incoming.stream_mut().send_mut().write_all(&bytes).await
}

/// Creates the stop future used by long-running Relay and Bob modes.
///
/// The future completes when the process receives either Ctrl-C (`SIGINT`) or
/// `SIGTERM`. Whichever arrives first starts the same orderly node shutdown.
///
/// # Errors
///
/// Returns an error when Tokio cannot install either Unix signal handler.
pub(crate) fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    // Install both streams before returning so setup failures reach main
    // before the role starts its node and background tasks.
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        // `select!` cancels the other wait after the first signal. The role
        // performs shutdown after this future returns.
        tokio::select! {
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use chrysalis::GuestListeners;
    use chrysalis::PidPrefix;
    use chrysalis::UnixSocketPath;
    use chrysalis::VsockDatagramAddr;
    use chrysalis::VsockDialAddr;
    use chrysalis::VsockListenAddr;
    use chrysalis::VsockNodeName;
    use tokio::sync::oneshot;

    use super::*;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

    fn test_dir(label: &str) -> PathBuf {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!("/tmp/chr-{label}-{}-{id}", std::process::id()));
        std::fs::create_dir(&path).expect("create test directory");
        path
    }

    async fn stop(rx: oneshot::Receiver<()>) {
        let _ = rx.await;
    }

    fn node_address(pid: Pid) -> DatagramAddr {
        DatagramAddr::from(&VsockDatagramAddr::Node(
            VsockNodeName::try_from(PidPrefix::from(pid).to_string()).expect("node name"),
        ))
    }

    fn unix_stream(path: &std::path::Path) -> UnixSocketPath {
        UnixSocketPath::try_from(path).expect("socket path")
    }

    /// Relay as a child's parent: `pid`, dialled at the Unix stream `path`.
    fn relay_parent(pid: Pid, path: &std::path::Path) -> Parent<HostDialAddr> {
        let address = HostDialAddr::try_from(VsockDialAddr::UnixStream(unix_stream(path)))
            .expect("a Unix stream stands in for the host");
        Parent::try_new(pid, address).expect("Relay's PID can be a parent")
    }

    #[test]
    fn identity_files_are_private_and_never_overwritten() {
        check_identities("identities", ONE_RELAY_ROLES);
        check_identities("identities-two-relays", TWO_RELAY_ROLES);
    }

    /// Writes `roles`' bundles and checks there is one per role, in order,
    /// each with its own PID, private, loadable and never overwritten.
    fn check_identities<const N: usize>(label: &str, roles: [&'static str; N]) {
        let dir = test_dir(label);
        let identities = write_identities(&dir, roles).expect("write identities");
        assert_eq!(
            identities
                .iter()
                .map(|identity| identity.name)
                .collect::<Vec<_>>(),
            roles,
            "one bundle per role, in the Python program's order"
        );
        let pids = identities
            .iter()
            .map(|identity| identity.pid)
            .collect::<HashSet<_>>();
        assert_eq!(pids.len(), N, "every role has its own PID");
        let original = roles.map(|name| {
            let path = dir.join(format!("{name}.pem"));
            let metadata = path.metadata().expect("identity metadata");
            assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
            let bundle = std::fs::read_to_string(path).expect("read identity");
            QuicIdentity::from_pem_bundle(&bundle, "localhost").expect("load identity");
            bundle
        });
        assert_eq!(
            write_identities(&dir, roles)
                .expect_err("existing identities must not be overwritten")
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        for (name, expected) in roles.into_iter().zip(original) {
            assert_eq!(
                std::fs::read_to_string(dir.join(format!("{name}.pem"))).expect("reread identity"),
                expected
            );
        }
        std::fs::remove_dir_all(dir).expect("remove test directory");
    }

    #[tokio::test]
    async fn three_roles_exchange_the_postcard_over_unix_streams() {
        let dir = test_dir("roles");
        let relay_path = dir.join("r");
        let [alice_identity, relay_identity, bob_identity] =
            identity::mutually_trusted_identities::<3>();
        let alice_pid = alice_identity.pid();
        let relay_pid = relay_identity.pid();
        let bob_pid = bob_identity.pid();

        let bob = Bob::start(
            bob_identity,
            relay_parent(relay_pid, &relay_path),
            alice_pid,
        )
        .await
        .expect("start Bob");
        let (stop_bob, bob_stop) = oneshot::channel();
        let bob_task = tokio::spawn(bob.serve(stop(bob_stop)));

        let alice_task = tokio::spawn(run_alice(
            alice_identity,
            relay_parent(relay_pid, &relay_path),
            bob_pid,
        ));
        assert!(!relay_path.exists(), "Relay must not be listening yet");

        let guests =
            GuestListeners::try_from(vec![VsockListenAddr::UnixStream(unix_stream(&relay_path))])
                .expect("one listener");
        let relay = Relay::start(relay_identity, VmCarriers::LocalOnlyHost { guests })
            .await
            .expect("start Relay");
        let (stop_relay, relay_stop) = oneshot::channel();
        let relay_task = tokio::spawn(relay.serve(stop(relay_stop)));

        let alice = tokio::time::timeout(Duration::from_secs(60), alice_task)
            .await
            .expect("Alice timed out")
            .expect("Alice task panicked")
            .expect("Alice failed");
        let _ = stop_bob.send(());
        let bob = tokio::time::timeout(Duration::from_secs(10), bob_task)
            .await
            .expect("Bob stop timed out")
            .expect("Bob task panicked")
            .expect("Bob failed");
        let _ = stop_relay.send(());
        let relay = tokio::time::timeout(Duration::from_secs(10), relay_task)
            .await
            .expect("Relay stop timed out")
            .expect("Relay task panicked")
            .expect("Relay failed");

        assert_eq!(alice.advertised, node_address(alice_pid));
        assert_eq!(bob.advertised, node_address(bob_pid));
        assert_eq!(relay.advertised, node_address(relay_pid));
        assert_eq!(bob.served, STREAM_COUNT + 1);
        assert!(bob.all_from_alice);
        std::fs::remove_dir_all(dir).expect("remove test directory");
    }
}
