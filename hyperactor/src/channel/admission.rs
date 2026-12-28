/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Peer admission for incoming `tls://` and `metatls://` connections.
//!
//! After TLS verifies the peer's certificate chain, Hyperactor asks the
//! registered [`PeerPolicy`] whether to admit the peer. It waits for the
//! decision before reading the first Monarch frame. If admission fails,
//! the listener logs why and closes the connection. The dialer sees only
//! that the connection closed.
//!
//! Register a policy once per process with [`set_peer_policy`]. All TLS
//! listeners in the process share that policy and a limit on how many
//! checks can run at once.
//!
//! If no policy is registered, a successful TLS handshake admits the peer
//! unless [`TLS_PEER_POLICY_REQUIRED`](crate::config::TLS_PEER_POLICY_REQUIRED)
//! is enabled.
//!
//! ## Invariants (ADM-*)
//!
//! - **ADM-1 (decide before reading messages).** Hyperactor admits or
//!   refuses the connection after the TLS handshake, before reading the
//!   first Monarch frame.
//! - **ADM-2 (require a policy when configured).** With
//!   `TLS_PEER_POLICY_REQUIRED` enabled, Hyperactor refuses incoming TLS
//!   connections if the process has no registered policy.
//! - **ADM-3 (deadline for a verdict).** Hyperactor waits up to
//!   [`TLS_PEER_POLICY_TIMEOUT`](crate::config::TLS_PEER_POLICY_TIMEOUT)
//!   for the policy's decision. It refuses the connection if the wait
//!   expires or the policy panics.
//! - **ADM-4 (limit concurrent policy checks).** Once
//!   [`TLS_PEER_POLICY_MAX_PENDING`](crate::config::TLS_PEER_POLICY_MAX_PENDING)
//!   checks are in flight, Hyperactor refuses new connections immediately.
//!   A check counts toward the limit until it finishes, even if its
//!   connection has already timed out. The limit is read once, when the
//!   policy is registered. A limit above [`Semaphore::MAX_PERMITS`]
//!   registers nothing.
//! - **ADM-5 (require a peer certificate).** If a policy is registered,
//!   Hyperactor refuses peers that present no certificate without calling
//!   the policy.
//! - **ADM-6 (no plaintext listener when protected).** A process that has
//!   registered a policy, or has `TLS_PEER_POLICY_REQUIRED` enabled, refuses
//!   to serve a channel that would accept plaintext TCP: a TCP socket whose
//!   advertised address isn't TLS. Serving fails before any connection is
//!   accepted. A plaintext listener authenticates no peer, so the policy
//!   can't apply to it. Each listener is judged when it binds: one bound
//!   before a policy is registered keeps serving, so a process registers its
//!   policy before it opens listeners, as Monarch's startup paths do.
//!   When `tcp://host:fdN` is the whole address,
//!   [`ChannelAddr::from_zmq_url_with_listener`] applies this rule
//!   before calling `listen()` on the descriptor.

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use hyperactor_config::NonZeroUsize;
use rustls::pki_types::CertificateDer;
use tokio::sync::Semaphore;

use crate::channel::ChannelAddr;
use crate::channel::net::ServerError;
use crate::config;

/// The connection addresses Hyperactor passes to a [`PeerPolicy`] alongside
/// the peer's certificate chain.
#[derive(Clone, Debug)]
pub struct PeerCtx {
    /// The peer's IP address and source port as reported by the socket.
    pub source: ChannelAddr,
    /// The channel address of the listener that accepted the connection.
    pub dest: ChannelAddr,
}

/// A policy's refusal, with the reason logged for it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Rejected(pub String);

/// Decides whether a peer may connect after TLS authenticates it.
///
/// Hyperactor waits for `admit` before reading the peer's first Monarch
/// frame. The task running `admit` shares a runtime with actor message
/// delivery. Run blocking work, including acquiring the Python GIL,
/// off that runtime and await its result.
#[async_trait]
pub trait PeerPolicy: Send + Sync + 'static {
    /// Hyperactor calls this at most once per incoming `tls://` or
    /// `metatls://` connection, after rustls verifies the peer. The peer's
    /// own certificate is always first in `chain`.
    async fn admit(&self, chain: &[CertificateDer<'static>], ctx: &PeerCtx)
    -> Result<(), Rejected>;
}

/// Why [`set_peer_policy`] registered nothing.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SetPeerPolicyError {
    /// The process already has a peer policy.
    #[error("this process already has a peer policy")]
    AlreadySet,
    /// `TLS_PEER_POLICY_MAX_PENDING` is above the most a semaphore can hold.
    #[error("TLS_PEER_POLICY_MAX_PENDING is {max}, above the limit of {limit}")]
    MaxPendingTooLarge {
        /// The configured limit.
        max: usize,
        /// The most a semaphore can hold.
        limit: usize,
    },
}

/// Why an incoming TLS connection was refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Refusal {
    /// This process requires a peer policy and has none registered (ADM-2).
    #[error("no peer policy is registered, and TLS_PEER_POLICY_REQUIRED is set")]
    NoPolicy,
    /// The peer presented no certificate for the policy to check (ADM-5).
    #[error("the peer presented no certificate")]
    NoCertificate,
    /// All slots for policy calls are in use (ADM-4).
    #[error("{max} peer policy calls are already in flight")]
    CapFull { max: NonZeroUsize },
    /// The policy did not return a decision before the deadline (ADM-3).
    #[error("the peer policy did not answer within {0:?}")]
    TimedOut(Duration),
    /// The policy task panicked or was cancelled (ADM-3).
    #[error("the peer policy failed: {0}")]
    PolicyFailed(String),
    /// The policy returned a decision to refuse the connection.
    #[error("{0}")]
    Policy(#[from] Rejected),
}

/// The process's peer policy and its concurrency limit.
/// [`set_peer_policy`] initializes it on the first successful registration.
static GATE: OnceLock<Gate> = OnceLock::new();

/// Register a peer policy for this process's TLS listeners.
///
/// The first successful registration sets the shared concurrency limit
/// from [`TLS_PEER_POLICY_MAX_PENDING`](crate::config::TLS_PEER_POLICY_MAX_PENDING).
/// Further calls return [`SetPeerPolicyError::AlreadySet`]. A limit above
/// [`Semaphore::MAX_PERMITS`] registers nothing and returns
/// [`SetPeerPolicyError::MaxPendingTooLarge`], checked first.
pub fn set_peer_policy(policy: Arc<dyn PeerPolicy>) -> Result<(), SetPeerPolicyError> {
    let max_pending = hyperactor_config::global::get(config::TLS_PEER_POLICY_MAX_PENDING);
    if max_pending.get() > Semaphore::MAX_PERMITS {
        return Err(SetPeerPolicyError::MaxPendingTooLarge {
            max: max_pending.get(),
            limit: Semaphore::MAX_PERMITS,
        });
    }
    GATE.set(Gate::new(policy, max_pending))
        .map_err(|_| SetPeerPolicyError::AlreadySet)
}

/// Decide whether to admit an incoming TLS connection.
///
/// The listener calls this after the TLS handshake, before reading the first
/// Monarch frame. If this returns a refusal, the listener logs the reason
/// and closes the connection.
pub(crate) async fn admit_incoming(
    chain: Vec<CertificateDer<'static>>,
    ctx: PeerCtx,
) -> Result<(), Refusal> {
    decide(GATE.get(), chain, ctx).await
}

/// Why ADM-6 refuses a plaintext listener.
const PLAINTEXT_REFUSAL: &str = "this process admits peers through a TLS peer policy, and a \
     plaintext listener can't apply it; serve tls:// or metatls://";

/// Whether this process admits peers through a policy, or requires one.
fn protected() -> bool {
    GATE.get().is_some() || hyperactor_config::global::get(config::TLS_PEER_POLICY_REQUIRED)
}

/// Refuse a plaintext TCP listener in a process that admits peers through a
/// policy, or requires one (ADM-6).
pub(crate) fn check_listener(addr: &ChannelAddr) -> Result<(), ServerError> {
    check_listener_when(protected(), addr)
}

/// Refuse the descriptor in a `tcp://host:fdN` address before it's adopted,
/// in a process that admits peers through a policy, or requires one (ADM-6).
pub(crate) fn check_adopted_plaintext(url: &str) -> anyhow::Result<()> {
    if protected() {
        anyhow::bail!("refusing the listener descriptor in {url}: {PLAINTEXT_REFUSAL}");
    }
    Ok(())
}

/// Taking `protected` as an argument lets tests exercise both cases without
/// changing the process-wide registration.
fn check_listener_when(protected: bool, addr: &ChannelAddr) -> Result<(), ServerError> {
    // The socket binds the innermost `bind_to`. The acceptor runs TLS only
    // if the address the listener advertises is TLS: an alias's `dial_to`,
    // or the address itself (`prepare_accepted_stream`).
    let (mut bound, advertised) = match addr {
        ChannelAddr::Alias { dial_to, bind_to } => (bind_to.as_ref(), dial_to.as_ref()),
        addr => (addr, addr),
    };
    while let ChannelAddr::Alias { bind_to, .. } = bound {
        bound = bind_to;
    }
    let tcp_socket = matches!(
        bound,
        ChannelAddr::Tcp(_) | ChannelAddr::Tls(_) | ChannelAddr::MetaTls(_)
    );
    if protected && tcp_socket && !advertised.transport().is_tls() {
        return Err(ServerError::Listen(
            addr.clone(),
            std::io::Error::other(PLAINTEXT_REFUSAL),
        ));
    }
    Ok(())
}

/// Decide whether a TLS connection may proceed after the handshake.
///
/// Taking the gate as an argument lets tests exercise both cases without
/// changing the process-wide registration.
async fn decide(
    gate: Option<&Gate>,
    chain: Vec<CertificateDer<'static>>,
    ctx: PeerCtx,
) -> Result<(), Refusal> {
    match gate {
        // The policy decides, and the configured timeout bounds the wait.
        Some(gate) => {
            let timeout = hyperactor_config::global::get(config::TLS_PEER_POLICY_TIMEOUT);
            gate.admit(chain, ctx, timeout).await
        }
        // With no policy, the handshake is enough unless one is required.
        None if hyperactor_config::global::get(config::TLS_PEER_POLICY_REQUIRED) => {
            Err(Refusal::NoPolicy)
        }
        None => Ok(()),
    }
}

/// Runs a registered peer policy and limits how many checks can run at once.
struct Gate {
    /// Decides whether to admit an authenticated peer.
    policy: Arc<dyn PeerPolicy>,
    /// Each check takes one permit and holds it until it finishes, even if
    /// the listener has stopped waiting.
    pending: Arc<Semaphore>,
    /// The maximum number of concurrent policy checks. Hyperactor includes
    /// this number in [`Refusal::CapFull`] when a new check would exceed it.
    max_pending: NonZeroUsize,
}

impl Gate {
    /// Create a gate for `policy` with all `max_pending` permits available.
    fn new(policy: Arc<dyn PeerPolicy>, max_pending: NonZeroUsize) -> Self {
        Self {
            policy,
            pending: Arc::new(Semaphore::new(max_pending.get())),
            max_pending,
        }
    }

    /// Ask the registered policy whether to admit this peer.
    ///
    /// Refuse immediately if the peer supplied no certificate or all permits
    /// are in use. Otherwise, start a policy task and wait up to `timeout` for
    /// its verdict. When the wait expires, refuse the connection. The task
    /// keeps running and counts toward the limit until it finishes.
    /// A panic or cancellation also refuses the connection.
    async fn admit(
        &self,
        chain: Vec<CertificateDer<'static>>,
        ctx: PeerCtx,
        timeout: Duration,
    ) -> Result<(), Refusal> {
        if chain.is_empty() {
            return Err(Refusal::NoCertificate);
        }
        // ADM-4: refuse at once rather than queue behind a full cap.
        let Ok(slot) = Arc::clone(&self.pending).try_acquire_owned() else {
            return Err(Refusal::CapFull {
                max: self.max_pending,
            });
        };
        let policy = Arc::clone(&self.policy);
        // The call runs in its own task, which holds the slot until the call
        // finishes, so a call that outlives its connection's wait still
        // counts against the cap (ADM-4).
        let call = tokio::spawn(async move {
            let verdict = policy.admit(&chain, &ctx).await;
            drop(slot);
            verdict
        });
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok(verdict)) => Ok(verdict?),
            Ok(Err(join_error)) => Err(Refusal::PolicyFailed(join_error.to_string())),
            Err(_) => Err(Refusal::TimedOut(timeout)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::fd::IntoRawFd;
    use std::os::fd::OwnedFd;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use nix::sys::socket::AddressFamily;
    use nix::sys::socket::SockFlag;
    use nix::sys::socket::SockType;
    use nix::sys::socket::SockaddrIn;
    use nix::sys::socket::bind;
    use nix::sys::socket::getsockname;
    use nix::sys::socket::socket;
    use tokio::sync::Notify;

    use super::*;

    fn ctx() -> PeerCtx {
        PeerCtx {
            source: ChannelAddr::any(crate::channel::ChannelTransport::Local),
            dest: ChannelAddr::any(crate::channel::ChannelTransport::Local),
        }
    }

    /// A chain with one placeholder certificate. The policies here don't
    /// read it.
    fn chain() -> Vec<CertificateDer<'static>> {
        vec![CertificateDer::from(vec![0u8])]
    }

    fn tcp() -> ChannelAddr {
        ChannelAddr::Tcp("127.0.0.1:0".parse().unwrap())
    }

    fn tls() -> ChannelAddr {
        ChannelAddr::Tls(crate::channel::TlsAddr::new("localhost", 0))
    }

    fn alias(dial_to: ChannelAddr, bind_to: ChannelAddr) -> ChannelAddr {
        ChannelAddr::Alias {
            dial_to: Box::new(dial_to),
            bind_to: Box::new(bind_to),
        }
    }

    /// ADM-6: a protected process refuses any listener whose acceptor would
    /// be plaintext TCP, through aliases too, and serves TLS and local
    /// listeners.
    #[test]
    fn test_protected_process_refuses_plaintext_listeners() {
        let refused = check_listener_when(true, &tcp()).expect_err("tcp:// is refused");
        assert!(
            refused.to_string().contains("can't apply it"),
            "the error names why: {refused}"
        );
        for plaintext in [
            alias(tcp(), tcp()),
            // A nested alias binds its innermost `bind_to`.
            alias(tcp(), alias(tcp(), tcp())),
            // A TLS socket that advertises a plaintext address accepts
            // without TLS.
            alias(tcp(), tls()),
        ] {
            assert!(
                check_listener_when(true, &plaintext).is_err(),
                "{plaintext} is refused"
            );
        }
        for allowed in [
            tls(),
            ChannelAddr::MetaTls(crate::channel::TlsAddr::new("localhost", 0)),
            // The acceptor follows the advertised TLS address.
            alias(tls(), tcp()),
            ChannelAddr::any(crate::channel::ChannelTransport::Unix),
        ] {
            assert!(
                check_listener_when(true, &allowed).is_ok(),
                "{allowed} still serves"
            );
        }
    }

    /// ADM-6: without a policy or the requirement, `tcp://` serves as before.
    #[test]
    fn test_unprotected_process_serves_plaintext_listeners() {
        assert!(
            check_listener_when(false, &tcp()).is_ok(),
            "tcp:// still serves"
        );
    }

    /// ADM-6: with the requirement on, the simplex, mux and duplex servers
    /// all refuse `tcp://`, and a Unix listener still serves. An adopted
    /// `tcp://` descriptor is refused before `listen()` and stays with its
    /// caller. The override is visible to every test in the process, so this
    /// runs in its own.
    #[tokio::test]
    async fn test_required_process_refuses_plaintext_on_every_server() {
        crate::testing::process_assertion::assert_termination_within(
            Duration::from_secs(60),
            || async {
                let lock = hyperactor_config::global::lock();
                let _required = lock.override_key(config::TLS_PEER_POLICY_REQUIRED, true);
                let refusals = [
                    crate::channel::serve::<u64>(tcp()).map(|_| ()),
                    crate::channel::serve_mux::<u64, u64, u64>(tcp(), None).map(|_| ()),
                    crate::channel::duplex::serve::<u64, u64>(tcp(), None)
                        .map(|_| ())
                        .map_err(Into::into),
                ];
                for (server, refusal) in ["simplex", "mux", "duplex"].iter().zip(refusals) {
                    let refused = refusal.expect_err("tcp:// is refused");
                    assert!(
                        refused.to_string().contains("can't apply it"),
                        "the {server} server refuses for ADM-6: {refused}"
                    );
                }
                assert!(
                    crate::channel::serve::<u64>(ChannelAddr::any(
                        crate::channel::ChannelTransport::Unix
                    ))
                    .is_ok(),
                    "a Unix listener still serves"
                );

                let socket = socket(
                    AddressFamily::Inet,
                    SockType::Stream,
                    SockFlag::empty(),
                    None,
                )
                .expect("a TCP socket");
                bind(socket.as_raw_fd(), &SockaddrIn::new(127, 0, 0, 1, 0))
                    .expect("bound to an ephemeral port");
                let bound = getsockname::<SockaddrIn>(socket.as_raw_fd()).expect("a bound name");
                // One owner at a time: the number now belongs to whoever
                // adopts it.
                let fd = socket.into_raw_fd();
                let url = format!("tcp://127.0.0.1:fd{fd}");
                let refused = ChannelAddr::from_zmq_url_with_listener(&url)
                    .expect_err("an adopted tcp:// descriptor is refused")
                    .to_string();
                assert!(
                    refused.contains(&url) && refused.contains("can't apply it"),
                    "the refusal names the address and ADM-6's reason: {refused}"
                );
                // SAFETY: `F_GETFD` reads a descriptor number's flags and never
                // closes it. A number that isn't open returns -1, the outcome
                // the assertion below rules out.
                let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
                assert_ne!(flags, -1, "the refused descriptor is still open");
                assert_eq!(
                    getsockname::<SockaddrIn>(fd).expect("still a socket"),
                    bound,
                    "it's still the socket that was handed over"
                );
                let probe = std::net::TcpStream::connect_timeout(
                    &std::net::SocketAddr::from((bound.ip(), bound.port())),
                    Duration::from_secs(1),
                );
                assert_eq!(
                    probe.map(drop).map_err(|error| error.kind()),
                    Err(std::io::ErrorKind::ConnectionRefused),
                    "the refused socket never listened"
                );
                // SAFETY: `fd` is the open socket checked above, and the
                // refused parse didn't adopt it, so this test is its only owner.
                drop(unsafe { OwnedFd::from_raw_fd(fd) });

                // libtest never exits 17, so the parent sees it only if this
                // body ran to the end.
                std::process::exit(17);
            },
            17,
        )
        .await
        .expect("the requirement test ran to the end in a fresh process");
    }

    /// Admits, or refuses with a fixed reason.
    struct Verdict(Result<(), Rejected>);

    #[async_trait]
    impl PeerPolicy for Verdict {
        async fn admit(
            &self,
            _chain: &[CertificateDer<'static>],
            _ctx: &PeerCtx,
        ) -> Result<(), Rejected> {
            self.0.clone()
        }
    }

    /// Waits until the test releases it, records that it finished, then
    /// admits.
    struct Held {
        release: Arc<Notify>,
        finished: Arc<AtomicBool>,
    }

    impl Held {
        fn new() -> (Arc<Self>, Arc<Notify>, Arc<AtomicBool>) {
            let release = Arc::new(Notify::new());
            let finished = Arc::new(AtomicBool::new(false));
            let held = Arc::new(Self {
                release: Arc::clone(&release),
                finished: Arc::clone(&finished),
            });
            (held, release, finished)
        }
    }

    #[async_trait]
    impl PeerPolicy for Held {
        async fn admit(
            &self,
            _chain: &[CertificateDer<'static>],
            _ctx: &PeerCtx,
        ) -> Result<(), Rejected> {
            self.release.notified().await;
            self.finished.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    struct Panics;

    #[async_trait]
    impl PeerPolicy for Panics {
        async fn admit(
            &self,
            _chain: &[CertificateDer<'static>],
            _ctx: &PeerCtx,
        ) -> Result<(), Rejected> {
            panic!("a policy that panics");
        }
    }

    const WAIT: Duration = Duration::from_secs(10);

    /// Waits until `gate` has `expected` free slots.
    async fn until_free_slots(gate: &Gate, expected: usize) {
        tokio::time::timeout(WAIT, async {
            while gate.pending.available_permits() != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the slot was released");
    }

    /// ADM-2: with a policy required and none registered, a connection is
    /// refused. The requirement is read from configuration.
    #[tokio::test]
    async fn test_required_without_policy_refuses() {
        // The requirement override is visible to every test in the
        // process, and ADM-6 refuses `tcp://` under it, so run in a
        // child process.
        crate::testing::process_assertion::assert_termination_within(
            Duration::from_secs(60),
            || async {
                let lock = hyperactor_config::global::lock();
                let _required = lock.override_key(config::TLS_PEER_POLICY_REQUIRED, true);
                assert_eq!(decide(None, chain(), ctx()).await, Err(Refusal::NoPolicy));
                // libtest never exits 17, so the parent sees it only if this
                // body ran to the end.
                std::process::exit(17);
            },
            17,
        )
        .await
        .expect("the requirement test ran to the end in a fresh process");
    }

    /// ADM-2: with no policy required and none registered, a connection is
    /// admitted.
    #[tokio::test]
    async fn test_not_required_without_policy_admits() {
        let lock = hyperactor_config::global::lock();
        let _required = lock.override_key(config::TLS_PEER_POLICY_REQUIRED, false);
        assert_eq!(decide(None, chain(), ctx()).await, Ok(()));
    }

    /// A registered policy's verdict stands, whether or not a policy is
    /// required.
    #[tokio::test]
    async fn test_registered_policy_decides() {
        // The requirement override is visible to every test in the
        // process, and ADM-6 refuses `tcp://` under it, so run in a
        // child process.
        crate::testing::process_assertion::assert_termination_within(
            Duration::from_secs(60),
            || async {
                let lock = hyperactor_config::global::lock();
                let _timeout = lock.override_key(config::TLS_PEER_POLICY_TIMEOUT, WAIT);
                let max_pending = NonZeroUsize::new(4).expect("4 is non-zero");
                {
                    let _required = lock.override_key(config::TLS_PEER_POLICY_REQUIRED, true);
                    let admits = Gate::new(Arc::new(Verdict(Ok(()))), max_pending);
                    assert_eq!(decide(Some(&admits), chain(), ctx()).await, Ok(()));
                }
                let _required = lock.override_key(config::TLS_PEER_POLICY_REQUIRED, false);
                let refuses = Gate::new(
                    Arc::new(Verdict(Err(Rejected("no".to_string())))),
                    max_pending,
                );
                assert_eq!(
                    decide(Some(&refuses), chain(), ctx()).await,
                    Err(Refusal::Policy(Rejected("no".to_string())))
                );
                // libtest never exits 17, so the parent sees it only if this
                // body ran to the end.
                std::process::exit(17);
            },
            17,
        )
        .await
        .expect("the registered-policy test ran to the end in a fresh process");
    }

    /// ADM-5: with a policy registered, a peer with no certificate is
    /// refused without asking the policy.
    #[tokio::test]
    async fn test_no_certificate_refuses_without_asking() {
        let gate = Gate::new(Arc::new(Panics), NonZeroUsize::MIN);
        assert_eq!(
            gate.admit(Vec::new(), ctx(), WAIT).await,
            Err(Refusal::NoCertificate)
        );
        assert_eq!(gate.pending.available_permits(), 1);
    }

    /// ADM-3, ADM-4: a call that doesn't answer within the configured
    /// timeout refuses its connection, and keeps its slot until it finishes.
    #[tokio::test]
    async fn test_unanswered_call_refuses_and_keeps_its_slot() {
        let (held, release, finished) = Held::new();
        let max_pending = NonZeroUsize::new(2).expect("2 is non-zero");
        let gate = Gate::new(held, max_pending);
        let timeout = Duration::from_millis(50);
        let lock = hyperactor_config::global::lock();
        let _timeout = lock.override_key(config::TLS_PEER_POLICY_TIMEOUT, timeout);
        assert_eq!(
            decide(Some(&gate), chain(), ctx()).await,
            Err(Refusal::TimedOut(timeout))
        );
        // Let any aborted task be dropped before checking: the call must
        // still be running, and still hold its slot.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!finished.load(Ordering::SeqCst));
        assert_eq!(gate.pending.available_permits(), 1);

        release.notify_one();
        until_free_slots(&gate, 2).await;
        assert!(
            finished.load(Ordering::SeqCst),
            "the call ran to completion after its connection was refused"
        );
    }

    /// ADM-4: with every slot held, a connection is refused at once.
    #[tokio::test]
    async fn test_full_cap_refuses_at_once() {
        let (held, release, _finished) = Held::new();
        let gate = Arc::new(Gate::new(held, NonZeroUsize::MIN));
        let first = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move { gate.admit(chain(), ctx(), WAIT).await }
        });
        until_free_slots(&gate, 0).await;
        // With the one slot held, the next connection is refused without
        // waiting for it.
        let second = tokio::time::timeout(Duration::from_secs(1), gate.admit(chain(), ctx(), WAIT))
            .await
            .expect("a full cap refuses at once");
        assert_eq!(
            second,
            Err(Refusal::CapFull {
                max: NonZeroUsize::MIN,
            })
        );

        release.notify_one();
        assert_eq!(first.await.unwrap(), Ok(()));
        until_free_slots(&gate, 1).await;
        // With the slot free again, a connection is admitted.
        release.notify_one();
        assert_eq!(gate.admit(chain(), ctx(), WAIT).await, Ok(()));
    }

    /// ADM-4: a limit above what Tokio's semaphore can hold is refused at
    /// registration, before any gate is built, so registration doesn't
    /// panic.
    #[test]
    fn test_cap_above_semaphore_limit_is_refused_at_registration() {
        let lock = hyperactor_config::global::lock();
        let too_many = NonZeroUsize::new(Semaphore::MAX_PERMITS + 1).expect("non-zero");
        let _max_pending = lock.override_key(config::TLS_PEER_POLICY_MAX_PENDING, too_many);
        assert_eq!(
            set_peer_policy(Arc::new(Verdict(Ok(())))),
            Err(SetPeerPolicyError::MaxPendingTooLarge {
                max: Semaphore::MAX_PERMITS + 1,
                limit: Semaphore::MAX_PERMITS,
            })
        );
    }

    /// ADM-3: a policy that panics refuses the connection, and frees its
    /// slot.
    #[tokio::test]
    async fn test_panicking_policy_refuses() {
        let gate = Gate::new(Arc::new(Panics), NonZeroUsize::MIN);
        let verdict = gate.admit(chain(), ctx(), WAIT).await;
        assert!(
            matches!(verdict, Err(Refusal::PolicyFailed(_))),
            "{verdict:?}"
        );
        until_free_slots(&gate, 1).await;
    }
}
