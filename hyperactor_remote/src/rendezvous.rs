/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A rendezvous is a broker. The server starts it and gives it a value to
//! offer. A connector asks for that value and brings a value of its own.
//! The broker matches the offer with the request and swaps the values.
//!
//! The address names the broker, the [protocol](RendezvousProtocol) says
//! what each side can send, and each `accept` call chooses the actual value.
//! Either side can send a string, an actor address, an actor reference, or
//! another type that meets the [`RendezvousValue`] bounds.
//!
//! ## Generator Example
//!
//! A generator actor is already running. A connector in another process
//! wants to probe it.
//!
//! - The **server** opens the rendezvous and offers the generator reference.
//!   In this example the server is a separate actor. The generator can also
//!   be the server and offer a reference to itself.
//! - The **connector** (the joiner in token-join) wants that reference. It
//!   supplies its own actor address so the server can log who connected.
//! - The **rendezvous actor** brokers that exchange.
//!
//! 1. The server calls [`open`]. This spawns one rendezvous actor as a child
//!    of the server actor and returns an [`Acceptor`] handle. The handle's
//!    [`RendezvousAddr`] names the rendezvous actor and looks like `id@location`.
//!    The server makes that address available to the process running the
//!    connector. For example, the server can write it to a file that process
//!    can read. A command-line flag or scheduler metadata can carry it too.
//! 2. The server calls [`Acceptor::accept`] to send an **offer** to the rendezvous
//!    actor. The offer contains the generator reference and the **result
//!    port** where the server wants to receive the connector's actor address.
//! 3. The connector passes the rendezvous address and its own actor address
//!    to [`connect`]. When the connector awaits the future, `connect` sends a
//!    **request** to the rendezvous actor and waits for a reply. The request
//!    carries the connector's actor address as the value for the server.
//!    `connect` also puts that same address in the [`ConnectRequestId`],
//!    which the rendezvous uses to track the request.
//! 4. The rendezvous actor matches the offer with the request. The connector
//!    gets the generator reference back from `connect` and can use it to
//!    probe the generator. The server gets the connector's actor address on
//!    its result port and can log it.
//!
//! Time runs downward. This exchange shows the offer arriving first.
//!
//! ```text
//!  Server actor                   Rendezvous actor                     Connector
//!        │                                                                 │
//! open   ├───────── spawn child ─────────▶●                                │
//!        │                                │                                │
//!        ├┄┄┄┄┄┄┄┄┄┄┄ share rendezvous address (e.g. in a file) ┄┄┄┄┄┄┄┄┄┄▶│
//!        │                                │                                │
//! accept ├── offer: generator ref, port ─▶│                                │
//!        │                                │                                │
//!        │                                │◀─── request: connector addr ───┤ connect
//!        │                                │                                │
//!        │                                ◆ match                          │
//!        │                                │                                │
//!        │◀──────── connector addr ───────┼──────── generator ref ────────▶│
//!        │    to the result port          │    in the reply to connect     │
//!        ▼                                ▼                                ▼
//! ```
//!
//! The connector can await the future from `connect` before the server calls
//! `accept`. When no offer is ready, the rendezvous actor queues a new, valid
//! request if the queue has room. The connector passes a deadline; the
//! rendezvous holds the request for the wait RDV-11 derives from it, and the
//! future waits for the answer until the deadline.
//!
//! A successful call to `accept` posts one offer. That offer stays available
//! until the rendezvous matches it with a request or stops. Another call to
//! `accept` on the same `Acceptor` handle posts a new offer at the same address.
//!
//! Each `accept` call supplies the server's value, and each `connect` call
//! supplies the connector's value. At the same address, the server can offer
//! the same generator reference again or a different one of the same type.
//! The connector can also supply a different value on each call. The
//! protocol fixes the types and checks each pair before the rendezvous
//! swaps the values.
//!
//! ## Protocols
//!
//! The server calls `open::<P>` and the connector calls `connect::<P>`.
//! They use the same protocol type `P`. Its [`RendezvousProtocol`]
//! implementation says what type of value each side sends, how to check a
//! pair, and how `connect` decides how long to ask the rendezvous to hold
//! an unmatched request. A rendezvous state for `P` takes that policy's
//! maximum wait, read when the state is created, as the longest it lets a
//! request wait (RDV-5).
//!
//! ```rust
//! # use hyperactor_remote::rendezvous::PairingRejection;
//! # use hyperactor_remote::rendezvous::WaitPolicy;
//! # use serde::Serialize;
//! # use serde::de::DeserializeOwned;
//! # use std::fmt;
//! # use typeuri::Named;
//! pub trait RendezvousValue:
//!     Named + Serialize + DeserializeOwned + Send + Sync + fmt::Debug + 'static
//! {
//! }
//!
//! pub trait RendezvousProtocol: Named + Send + Sync + 'static {
//!     type Provides: RendezvousValue;
//!     type InExchangeFor: RendezvousValue;
//!
//!     fn check(
//!         _offered: &Self::Provides,
//!         _connector_value: &Self::InExchangeFor,
//!     ) -> Result<(), PairingRejection> {
//!         Ok(())
//!     }
//!
//!     fn wait_policy() -> WaitPolicy {
//!         WaitPolicy::configured()
//!     }
//! }
//! ```
//!
//! Any type that meets [`RendezvousValue`]'s requirements automatically
//! implements it and can be used for either side of the exchange. In this
//! example, `Provides` is an [`ActorRef`] to the generator. `InExchangeFor`
//! is the connector's [`ActorAddr`]. The rendezvous calls `check` with both
//! values. The default check accepts the pair.
//!
//! [`connect`] encodes the connector's value as a `wirevalue::Any` and sends
//! a [`RendezvousRequest::Connect`] carrying that value and the protocol
//! name from `P::typename()`. The message type is the same for every protocol.
//! The rendezvous checks the name against the protocol it was opened with
//! and rejects a mismatch before decoding the value.
//!
//! [`connect`] sends requests to the actor at the address it receives.
//! [`open`] starts the built-in rendezvous actor. To use a custom rendezvous
//! actor, bind it as [`RendezvousLike`] and pass its address to `connect`.
//! The actor must handle the `Connect` and `CancelConnect` variants of
//! [`RendezvousRequest`], answer connection attempts with [`ConnectReply`],
//! and follow RDV-2 through RDV-4.
//!
//! The caller of `accept` and the rendezvous actor run in the same OS
//! process, so `accept` can queue an [`Offer`] in the actor's mailbox through
//! a local [`ActorHandle`]. The actor schedules an [`Expire`] message to
//! itself when it queues a request.
//! A custom rendezvous chooses how it supplies offers and expires waiting
//! requests.
//!
//! An existing actor can also be its own rendezvous, with the built-in
//! rendezvous's matching and commit rules, by hosting a [`RendezvousState`].
//! It handles [`RendezvousRequest`], [`Offer`] and [`Expire`] by passing
//! each to the state, and the [`Offers`] handle from
//! [`RendezvousState::open`] posts its offers. A hosted state closes when
//! its host calls [`RendezvousState::close`], not when the host stops.
//!
//! ## Request IDs
//!
//! A [`ConnectRequestId`] combines the sender's actor address with a request
//! number. Each process has one counter shared by all its connectors.
//! Suppose actors A and B share a process and post in the order A, B, A.
//! Their IDs might be `(A, 1)`, `(B, 2)`, and `(A, 3)`. `connect` takes a
//! number and posts the request under one lock, so each actor's requests go
//! out in number order.
//!
//! The rendezvous keeps separate records for each actor address. It remembers
//! the numbers still waiting for an offer and the highest number it has
//! finished by matching, rejecting, expiring, or cancelling a request. It
//! ignores another copy of a queued request. Otherwise, it rejects a number
//! at or below the highest finished number as stale. `CancelConnect` carries
//! the same ID to identify the request to withdraw. A closed rendezvous
//! refuses every request and records neither requests nor cancellations.
//!
//! ## Rendezvous invariants (RDV-*)
//!
//! - **RDV-1 (one pairing per offer).** A match uses one offer and answers one
//!   `connect` request. The rendezvous posts the server's value to the
//!   connector's reply port and the connector's value to the offer's result port.
//! - **RDV-2 (check before commit).** A request commits only after the
//!   interface check (its protocol's type URI), decoding its value, the
//!   protocol's check, and encoding the server's result all succeed. A
//!   failure leaves the offer available for another request.
//! - **RDV-3 (spent at most once).** A request id commits at most once. A
//!   duplicate of a queued request is ignored. A request whose number is at or
//!   below its connector's highest finished number, and isn't queued, is
//!   refused as stale, with no time window.
//! - **RDV-4 (expired or cancelled requests never commit).** The wait starts
//!   when the rendezvous begins handling the request. A request whose wait
//!   ends in the queue or during matching gets [`ConnectReply::Expired`].
//!   A cancel removes a queued request, and while the rendezvous is open, a
//!   cancel for a number not yet seen marks it finished. A cancel after the
//!   commit undoes nothing.
//! - **RDV-5 (bounded).** A rendezvous's wait limit is the maximum wait of
//!   its protocol's [`WaitPolicy`] when its state is created, and whoever
//!   opens the state sets its queue limit. [`open`] reads the queue limit
//!   from [`RENDEZVOUS_MAX_QUEUED`], and the default policy reads
//!   [`RENDEZVOUS_MAX_WAIT`]. The rendezvous rejects requests that exceed
//!   either limit or whose deadline can't be represented by the runtime clock.
//! - **RDV-6 (numbers follow posting order).** A connector takes its request's
//!   number and posts the request in one step, under one lock, so its requests
//!   arrive in number order.
//! - **RDV-7 (stopping fails queued offers and requests).** During orderly
//!   shutdown, the rendezvous posts [`Accepted::Failed`] to the result port of
//!   each offer in its offer queue, and [`ConnectReply::Rejected`] to the
//!   reply port of each request in its waiting queue. A hosted rendezvous
//!   does this when its host closes it, and then refuses later requests and
//!   fails later offers the same way.
//! - **RDV-8 (failures stay local).** Requests and cancels are posted without
//!   returning undeliverable messages, so a stopped rendezvous never faults
//!   the connector; it fails at its own deadline. Replies and accept results
//!   are posted the same way, so a departed connector or a closed result port
//!   never faults the rendezvous.
//! - **RDV-9 (addresses are dialable text).** A [`RendezvousAddr`] names an
//!   actor at any location Hyperactor's dial parser accepts, possibly behind
//!   `Via` hops, and prints as text that parses back to it. Bind-only forms,
//!   unknown transports, and reserved `?` suffixes are refused. TCP aliases
//!   and listener-adopting `fd` ports are refused without adopting a
//!   listener. A Chrysalis `?join=` suffix produces
//!   [`AddressError::JoinUnsupported`].
//!   The first `?` starts the suffix, so a location whose text contains `?`,
//!   such as a Unix path with `?` in it, has no rendezvous address.
//! - **RDV-10 (accept reports an offer it can't post).** [`Acceptor::accept`]
//!   returns an error and posts nothing when the offered value can't be
//!   encoded or the rendezvous actor can't accept the offer, as when it has
//!   stopped. It never reports success for an offer the rendezvous's mailbox
//!   refused. [`Offers::accept`] does the same, and also refuses once its
//!   rendezvous state has closed.
//! - **RDV-11 (the deadline bounds `connect`).** If no time is left when
//!   `connect` checks the deadline before sending, it posts nothing. The
//!   protocol's [`WaitPolicy`] determines how long the request asks the
//!   rendezvous to hold it. Starting with the time left, the policy sets
//!   aside the reply margin or half that time, whichever is smaller, and
//!   caps the result at its maximum wait. The default,
//!   [`WaitPolicy::configured`], reads [`RENDEZVOUS_REPLY_MARGIN`] and
//!   [`RENDEZVOUS_MAX_WAIT`]. `connect` stops waiting at the deadline, and a
//!   ready reply wins.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::fmt;
use std::marker::PhantomData;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use async_trait::async_trait;
use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::ActorHandle;
use hyperactor::ActorRef;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor::Location;
use hyperactor::OncePortRef;
use hyperactor::PortRef;
use hyperactor::actor::ActorError;
use hyperactor::channel::DialAddrParseError;
use hyperactor::context;
use hyperactor::mailbox::MailboxSenderError;
use hyperactor::mailbox::MailboxSenderErrorKind;
use hyperactor_config::global;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::runtime::Handle;
use tokio::time::Instant;
use typeuri::Named;

use crate::config::RENDEZVOUS_MAX_QUEUED;
use crate::config::RENDEZVOUS_MAX_WAIT;
use crate::config::RENDEZVOUS_REPLY_MARGIN;

/// A value exchanged through a rendezvous.
pub trait RendezvousValue:
    Named + Serialize + DeserializeOwned + Send + Sync + fmt::Debug + 'static
{
}

impl<T> RendezvousValue for T where
    T: Named + Serialize + DeserializeOwned + Send + Sync + fmt::Debug + 'static
{
}

/// What the server provides in exchange for a value from the connector.
///
/// `check` decides whether a particular pair can be exchanged.
pub trait RendezvousProtocol: Named + Send + Sync + 'static {
    /// The type of value the server provides to the connector.
    type Provides: RendezvousValue;
    /// The type of value the server expects in exchange. The rendezvous
    /// delivers it to the result port passed to `accept`.
    type InExchangeFor: RendezvousValue;

    /// Check a request against the offer it would take. An error rejects the
    /// request and keeps the offer (RDV-2).
    fn check(
        _offered: &Self::Provides,
        _connector_value: &Self::InExchangeFor,
    ) -> Result<(), PairingRejection> {
        Ok(())
    }

    /// The policy [`connect`] uses to decide how long to ask the rendezvous
    /// to hold an unmatched request (RDV-11). Its maximum wait, read when a
    /// rendezvous state is created, is also the most that rendezvous allows,
    /// and it rejects requests that ask for more (RDV-5).
    fn wait_policy() -> WaitPolicy {
        WaitPolicy::configured()
    }
}

/// Why [`RendezvousProtocol::check`] rejected a proposed pairing.
///
/// When `check` returns `Err(PairingRejection { reason })`, the built-in
/// rendezvous sends `ConnectReply::Rejected { reason }` to the request's
/// reply port.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct PairingRejection {
    /// Concise lowercase reason.
    pub reason: String,
}

impl PairingRejection {
    /// A rejection with this reason.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// Identifies a connection request (RDV-3, RDV-6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Named)]
pub struct ConnectRequestId {
    /// The address of the actor instance that posted the request.
    pub connector: ActorAddr,
    /// The sequence number assigned when the request was posted.
    pub number: u64,
}
wirevalue::register_type!(ConnectRequestId);

/// A request for an offer.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
pub struct ConnectRequest {
    /// This request's id.
    pub id: ConnectRequestId,
    /// The type URI of `P` in `connect::<P>`. The built-in rendezvous checks
    /// it against the protocol chosen at `open`.
    pub protocol: String,
    /// The connector's value, erased.
    pub value: wirevalue::Any,
    /// How long the request may wait for an offer.
    pub wait: Duration,
    /// Where the rendezvous sends its one reply.
    pub reply: OncePortRef<ConnectReply>,
}
wirevalue::register_type!(ConnectRequest);

/// Messages a rendezvous actor handles for connection attempts.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
pub enum RendezvousRequest {
    /// Submit the connector's value and ask for an offer in return. The
    /// rendezvous sends its answer to the reply port in the request.
    Connect(Box<ConnectRequest>),
    /// Withdraw a connection request by ID. If the cancellation reaches an
    /// open rendezvous first, the rendezvous rejects a later request with
    /// that ID as stale. A completed match stands.
    CancelConnect {
        /// The original request's ID, including the connector address and
        /// request number.
        id: ConnectRequestId,
    },
}
wirevalue::register_type!(RendezvousRequest);

/// A rendezvous's reply to a connection attempt.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
pub enum ConnectReply {
    /// The request took an offer.
    Paired {
        /// The offered value, erased.
        value: wirevalue::Any,
    },
    /// The rendezvous refused the request and left any pending offer available.
    /// If the protocol check failed, `reason` comes from its
    /// [`PairingRejection`]. The rendezvous can also supply a reason itself,
    /// for example when its queue is full.
    Rejected {
        /// Concise lowercase reason.
        reason: String,
    },
    /// The request's wait ended before an offer it could take was posted.
    Expired,
}
wirevalue::register_type!(ConnectReply);

// `handle.bind::<RendezvousLike>()` registers a mailbox port on that actor
// for `RendezvousRequest` and returns its `ActorRef<RendezvousLike>`.
// Requests sent to that port go to the actor's `Handler<RendezvousRequest>`.
hyperactor::behavior!(RendezvousLike, RendezvousRequest);

/// The outcome of an offer, sent to the result port the server passed to
/// [`Acceptor::accept`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Named)]
#[serde(bound(serialize = "R: RendezvousValue"))]
#[serde(bound(deserialize = "R: RendezvousValue"))]
pub enum Accepted<R: RendezvousValue> {
    /// A connector took the offer.
    Paired {
        /// The connector's value.
        peer: R,
    },
    /// The offer was not taken.
    Failed {
        /// Concise lowercase reason.
        reason: String,
    },
}

/// An error constructing a [`RendezvousAddr`] from a string or an existing
/// [`ActorAddr`].
#[derive(Debug, thiserror::Error)]
pub enum AddressError {
    /// The address carries a `?join=` locator.
    #[error("chrysalis join locators are not supported yet")]
    JoinUnsupported,
    /// The address doesn't parse.
    #[error("malformed rendezvous address {address}: {reason}")]
    Malformed {
        /// The address as given.
        address: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The location tells the server how to listen. For example,
    /// `tcp://0.0.0.0:9000` means all local interfaces, and
    /// `tcp://127.0.0.1:0` asks the OS to choose a port. A connector needs
    /// a specific host address and the actual port.
    #[error("rendezvous address {address} is bind-only: {reason}")]
    BindOnly {
        /// The address as given.
        address: String,
        /// Why it can't be dialed.
        reason: String,
    },
    /// A transport scheme Hyperactor's dial parser doesn't know.
    #[error("rendezvous address {address} uses unsupported transport {transport}")]
    Unsupported {
        /// The address as given.
        address: String,
        /// The transport's scheme.
        transport: String,
    },
}

impl AddressError {
    /// Report a parse failure with the original input and its cause.
    fn malformed(address: &str, reason: impl Into<String>) -> Self {
        Self::Malformed {
            address: address.to_string(),
            reason: reason.into(),
        }
    }

    /// Report a listener setting in an address meant for dialing.
    fn bind_only(address: &str, reason: &str) -> Self {
        Self::BindOnly {
            address: address.to_string(),
            reason: reason.to_string(),
        }
    }

    /// Report a transport scheme the dial parser doesn't know.
    fn unsupported(address: &str, transport: impl Into<String>) -> Self {
        Self::Unsupported {
            address: address.to_string(),
            transport: transport.into(),
        }
    }

    /// Translate a Hyperactor dial parse error and attach the original input.
    fn from_dial_error(address: &str, error: DialAddrParseError) -> Self {
        match error {
            DialAddrParseError::BindOnly(reason) => Self::bind_only(address, reason),
            DialAddrParseError::UnsupportedScheme(transport) => {
                Self::unsupported(address, transport)
            }
            DialAddrParseError::Malformed(error) => Self::malformed(address, error.to_string()),
        }
    }
}

/// A rendezvous's address: its actor address, `id@location`.
///
/// It names an actor at a dialable location and prints as text that parses
/// back to it (RDV-9). `?` is reserved for a suffix: `?join=<locator>` will
/// carry a Chrysalis join locator. A location whose text contains `?` has no
/// rendezvous address.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RendezvousAddr(ActorAddr);

impl RendezvousAddr {
    /// The rendezvous's actor address.
    pub fn actor_addr(&self) -> &ActorAddr {
        &self.0
    }

    /// Get the typed reference `connect` uses to find the request handler port.
    fn rendezvous(&self) -> ActorRef<RendezvousLike> {
        // SAFETY: This is an unchecked assertion that the actor at this
        // address has `RendezvousLike` bound. `open` binds the behavior before
        // returning the address. For an externally supplied address, the
        // publisher must provide that guarantee. Parsing checks syntax and
        // the dial location.
        ActorRef::attest(self.0.clone())
    }
}

impl TryFrom<ActorAddr> for RendezvousAddr {
    type Error = AddressError;

    /// Accept an actor address whose printed form is a valid address, so the
    /// result round-trips through [`Display`](fmt::Display) and [`FromStr`].
    fn try_from(actor_addr: ActorAddr) -> Result<Self, Self::Error> {
        actor_addr.to_string().parse()
    }
}

impl fmt::Display for RendezvousAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl FromStr for RendezvousAddr {
    type Err = AddressError;

    /// Parse a published rendezvous address in `id@location` form.
    ///
    /// `?join=` is reserved for Chrysalis and returns
    /// [`AddressError::JoinUnsupported`] today. Any other `?` suffix is
    /// malformed. An address with no `?` goes to Hyperactor's dial parser.
    fn from_str(address: &str) -> Result<Self, Self::Err> {
        if let Some((_, suffix)) = address.split_once('?') {
            if suffix.starts_with("join=") {
                return Err(AddressError::JoinUnsupported);
            }
            return Err(AddressError::malformed(address, "unknown suffix after '?'"));
        }

        // RDV-9: parse as a dial address.
        ActorAddr::from_dial_str(address)
            .map(Self)
            .map_err(|error| AddressError::from_dial_error(address, error))
    }
}

/// Start a rendezvous as a child of the calling actor.
///
/// The returned [`Acceptor`] lets the caller share the child's
/// [`Acceptor::address`] before posting the first offer with [`Acceptor::accept`].
/// Shutting down the calling actor stops the child. To stop a rendezvous
/// opened from a standalone [`hyperactor::Client`], await
/// [`Instance::stop_children`] before dropping the client.
///
/// Returns [`AddressError`] before spawning if the proc's advertised location
/// fails the rendezvous address checks (RDV-9). If the location changes during
/// spawn and the child's address fails those checks, `open` asks the child
/// to stop before returning the address error.
pub fn open<P: RendezvousProtocol>(
    this: &impl context::Actor,
) -> Result<Acceptor<P>, AddressError> {
    let instance = this.instance();

    // A proc can have a bind-only default location, such as `tcp://[::]:0`.
    // Check it with the caller's actor ID so an invalid address fails before
    // the rendezvous child is created.
    check_location(instance.self_addr(), instance.proc().default_location())?;

    let state = RendezvousState::<P>::new(global::get(RENDEZVOUS_MAX_QUEUED));
    // Keep a clone of the flag for `Offers`, which needs the handle
    // returned by spawn.
    let open = Arc::clone(&state.open);
    let handle = instance.spawn(Rendezvous { state });

    // Open the rendezvous child's mailbox port so it can receive
    // `RendezvousRequest` messages.
    let rendezvous: ActorRef<RendezvousLike> = handle.bind();

    // The proc's default location can change after the first check. Check
    // the address of the bound actor before sharing it.
    let address = match RendezvousAddr::try_from(rendezvous.actor_addr().clone()) {
        Ok(address) => address,
        Err(error) => {
            let _ = handle.stop("unusable rendezvous address");
            return Err(error);
        }
    };

    Ok(Acceptor {
        offers: Offers::new(handle, open),
        address,
    })
}

/// Check that an actor on `owner`'s proc, at `location`, would have a valid
/// address, the way [`RendezvousAddr::from_str`] checks one.
fn check_location(owner: &ActorAddr, location: Location) -> Result<(), AddressError> {
    RendezvousAddr::try_from(ActorAddr::new(owner.id().clone(), location)).map(|_| ())
}

/// Handle for the rendezvous actor started by [`open`].
///
/// Use [`Acceptor::address`] to get the address a connector passes to
/// [`connect`]. Use [`Acceptor::accept`] to post one offer at that address.
///
/// The rendezvous actor can keep running after this handle is dropped.
/// See [`open`] for the shutdown rules for actors and standalone clients.
pub struct Acceptor<P: RendezvousProtocol> {
    /// Posts offers to the rendezvous actor.
    offers: Offers<P, Rendezvous<P>>,
    /// Validated address to share with callers of `connect`, cached at
    /// `open` so [`Acceptor::address`] can return it by reference.
    address: RendezvousAddr,
}

impl<P: RendezvousProtocol> Acceptor<P> {
    /// The rendezvous's address, to hand to connectors.
    pub fn address(&self) -> &RendezvousAddr {
        &self.address
    }

    /// Post one offer. On a match, the rendezvous sends the connector's value
    /// to `result`. During orderly shutdown, it posts [`Accepted::Failed`] for
    /// each offer in its offer queue.
    ///
    /// Returns [`AcceptError::Encode`] if the value can't be encoded, and
    /// [`AcceptError::Delivery`] if the rendezvous refuses the offer, as it
    /// does once stopping has closed it to new messages. Either way `accept`
    /// posts nothing (RDV-10). Success means the rendezvous's mailbox
    /// accepted the offer.
    pub fn accept(
        &self,
        cx: &impl context::Actor,
        offered: P::Provides,
        result: PortRef<Accepted<P::InExchangeFor>>,
    ) -> Result<(), AcceptError> {
        self.offers.accept(cx, offered, result)
    }
}

/// Posts offers to actor `A`'s mailbox. That actor holds the rendezvous
/// state.
///
/// [`RendezvousState::open`] returns this handle for an actor that hosts its
/// own rendezvous. For the built-in actor, [`Acceptor`] pairs the handle with
/// the address checked by [`open`].
pub struct Offers<P: RendezvousProtocol, A: Handler<Offer<P>>> {
    /// Local handle `accept` uses to post offers to the hosting actor.
    handle: ActorHandle<A>,
    /// The open flag shared with the receiving actor's [`RendezvousState`].
    open: Arc<Mutex<bool>>,
    /// The protocol of the offers it posts. A function pointer keeps `Offers`,
    /// and so `Acceptor`, `Send`, `Sync` and `Unpin` whatever `P` is.
    protocol: PhantomData<fn() -> P>,
}

impl<P: RendezvousProtocol, A: Handler<Offer<P>>> Offers<P, A> {
    /// Create an offer handle that shares the receiving state's open flag.
    fn new(handle: ActorHandle<A>, open: Arc<Mutex<bool>>) -> Self {
        Self {
            handle,
            open,
            protocol: PhantomData,
        }
    }

    /// Post one offer to the actor's mailbox. On a match, the rendezvous
    /// sends the connector's value to `result`.
    ///
    /// Return [`AcceptError::Encode`] if the offered value cannot be encoded,
    /// or [`AcceptError::Delivery`] if the rendezvous is closed or the mailbox
    /// refuses the offer (RDV-10).
    ///
    /// If an offer is still waiting when the rendezvous closes, or the
    /// actor handles it after close, `result` receives [`Accepted::Failed`]
    /// with the reason passed to `close` (RDV-7).
    pub fn accept(
        &self,
        cx: &impl context::Actor,
        offered: P::Provides,
        result: PortRef<Accepted<P::InExchangeFor>>,
    ) -> Result<(), AcceptError> {
        if !*self.open.lock().unwrap_or_else(PoisonError::into_inner) {
            return Err(self.closed());
        }
        // Encode without the lock `close` takes, so a slow serializer can't
        // hold up `close`. `close` may run meanwhile, so check again, and
        // keep the lock through the post so no offer is posted after it.
        let value = wirevalue::Any::serialize(&offered)?;
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if !*open {
            return Err(self.closed());
        }
        self.handle.try_post(
            cx,
            Offer {
                offered,
                value,
                result,
            },
        )?;
        Ok(())
    }

    /// The error `accept` returns once the rendezvous state has closed.
    fn closed(&self) -> AcceptError {
        AcceptError::Delivery(MailboxSenderError::new_unbound::<Offer<P>>(
            self.handle.actor_addr().clone(),
            MailboxSenderErrorKind::Closed,
        ))
    }
}

/// Why [`Acceptor::accept`] posted no offer.
#[derive(Debug, thiserror::Error)]
pub enum AcceptError {
    /// Serialization of the offered value failed before `accept` could post it.
    #[error("cannot encode the offered value: {0}")]
    Encode(#[from] wirevalue::Error),
    /// The rendezvous actor refused the offer, so it was never enqueued. A
    /// stopping rendezvous refuses offers once it has closed itself to new
    /// messages, and a stopped one refuses them all. An offer posted earlier
    /// in its stop is accepted. An owner that stops normally waits for its
    /// children to stop before its own cleanup runs, a wait bounded by
    /// `CLEANUP_TIMEOUT`, so `accept` called from that cleanup usually gets
    /// this error. A rendezvous state refuses every offer once it has
    /// closed.
    #[error("the rendezvous refused the offer: {0}")]
    Delivery(#[from] MailboxSenderError),
}

/// Ask the rendezvous at `address` for an offer and supply `connector_value`
/// for the server. On a match, `connect` returns the offered value and the
/// rendezvous sends `connector_value` to the result port passed to `accept`.
///
/// `connect` waits for the outcome until `deadline`. Immediately before
/// posting, it asks the rendezvous to hold the request for the time left,
/// less the reply margin of `P`'s wait policy or half the time left,
/// whichever is smaller, and at most the policy's maximum wait (RDV-11).
/// The rendezvous rejects waits above its own maximum (RDV-5), and replies
/// [`ConnectReply::Expired`] if the request is still pending when its wait
/// ends. When `connect` receives an expiry reply, it returns
/// [`ConnectError::Expired`].
///
/// If no time is left, `connect` posts nothing and returns
/// [`ConnectError::TimedOut`]. If no reply comes by `deadline`, it posts
/// [`RendezvousRequest::CancelConnect`] for the request (RDV-4) and returns
/// [`ConnectError::TimedOut`]. It posts the same cancellation if the reply
/// port fails, or if the future is dropped after sending the request. A
/// request that committed before the cancel arrived has still spent its
/// offer.
pub async fn connect<P: RendezvousProtocol>(
    cx: &impl context::Actor,
    address: &RendezvousAddr,
    connector_value: P::InExchangeFor,
    deadline: Instant,
) -> Result<P::Provides, ConnectError> {
    let policy = P::wait_policy();
    let value = wirevalue::Any::serialize(&connector_value)?;
    // Open a one-shot reply port on the calling actor for this request.
    // The request carries the port's address, and `connect` waits on its receiver.
    let (reply, reply_rx) = cx.instance().open_once_port::<ConnectReply>();

    let rendezvous_ref = address.rendezvous();
    let mut request_port = rendezvous_ref.port::<RendezvousRequest>();
    // RDV-8: Suppress undeliverable returns on this local `PortRef`. If the
    // rendezvous has stopped, `connect` reaches its own deadline.
    request_port.return_undeliverable(false);

    // RDV-6, RDV-11: Assign the request ID and send under the same lock.
    // Calculate the request's wait from the time left just before sending.
    let posted = post_numbered(cx, &request_port, |id| {
        let left = deadline.checked_duration_since(Instant::now())?;
        Some(RendezvousRequest::Connect(Box::new(ConnectRequest {
            id,
            protocol: P::typename().to_string(),
            value,
            wait: policy.request_wait(left)?,
            reply: reply.bind(),
        })))
    });
    let Some(id) = posted else {
        return Err(ConnectError::TimedOut);
    };
    // RDV-4: A queued request left behind by a caller that stopped waiting
    // would spend the next offer on a connector that is gone. Until the
    // rendezvous answers, dropping this guard withdraws the request. That
    // covers a local timeout, a failed reply port, and a caller dropping
    // this future, for example from an outer `select!`.
    let pending = Withdraw {
        cx,
        port: &request_port,
        id: Some(id),
        // `connect` is being polled, so this is the caller's runtime.
        runtime: Handle::try_current().ok(),
    };

    // The rendezvous can report expiry in a reply. A local timeout sends
    // `CancelConnect` with the ID of the posted request.
    let reply = match tokio::time::timeout_at(deadline, reply_rx.recv()).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(err)) => {
            // No reply can arrive now, so withdraw the request.
            drop(pending);
            return Err(ConnectError::Receive(err.into()));
        }
        Err(_) => {
            // The request may still be queued at the rendezvous. Ask it to
            // withdraw the request. A match made before the cancel arrives
            // stands.
            drop(pending);
            return Err(ConnectError::TimedOut);
        }
    };
    pending.answered();
    match reply {
        ConnectReply::Paired { value } => Ok(value.deserialized()?),
        ConnectReply::Rejected { reason } => Err(ConnectError::Rejected { reason }),
        ConnectReply::Expired => Err(ConnectError::Expired),
    }
}

/// Withdraws a posted request when dropped, unless the rendezvous answered
/// it first (RDV-4).
struct Withdraw<'a, C: context::Actor> {
    /// The connector that posted the request.
    cx: &'a C,
    /// The rendezvous request port, with undeliverable returns suppressed
    /// (RDV-8).
    port: &'a PortRef<RendezvousRequest>,
    /// The posted request's ID, or `None` once the rendezvous has answered.
    id: Option<ConnectRequestId>,
    /// The Tokio runtime that polled `connect`, entered while posting the
    /// cancel.
    ///
    /// `post` looks like a plain send, but when no usable connection to the
    /// rendezvous is cached, it dials a new one, and dialing spawns a task.
    /// Hyperactor spawns it on the runtime installed by
    /// `hyperactor::initialize`, or else on the ambient Tokio runtime, and
    /// panics if there is neither. Monarch's Python extension and bootstrap
    /// binaries install one. A bare Rust caller may not, and it can drop a
    /// pending `connect` future outside any runtime, for example after
    /// leaving `block_on`. A panic in `drop` would lose the cancel, and it
    /// would abort the process if the caller were already unwinding.
    runtime: Option<Handle>,
}

impl<C: context::Actor> Withdraw<'_, C> {
    /// Record that the rendezvous answered, so nothing is left to withdraw.
    fn answered(mut self) {
        self.id = None;
    }
}

impl<C: context::Actor> Drop for Withdraw<'_, C> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            // See `runtime`: posting can dial, and this drop may run outside
            // any runtime.
            let _entered = self.runtime.as_ref().map(Handle::enter);
            self.port
                .post(self.cx, RendezvousRequest::CancelConnect { id });
        }
    }
}

/// Take the next request number and post the request built from it, in one
/// step (RDV-6).
///
/// One counter serves every connector in the process, so each connector's
/// numbers go up, and holding the lock across the post keeps them in posting
/// order. Hyperactor delivers messages in order between a sender and a
/// receiver.
fn post_numbered(
    cx: &impl context::Actor,
    port: &PortRef<RendezvousRequest>,
    request: impl FnOnce(ConnectRequestId) -> Option<RendezvousRequest>,
) -> Option<ConnectRequestId> {
    static LAST_NUMBER: Mutex<u64> = Mutex::new(0);
    // A panic while building or posting a request under this lock, for
    // example when `post` dials outside any runtime (see
    // `Withdraw::runtime`), poisons it. The lock guards only a counter,
    // which stays valid: the number is taken before the post, so later
    // numbers still go up. Use the lock anyway, so that one panic doesn't
    // make every later `connect` in the process panic here.
    let mut last = LAST_NUMBER.lock().unwrap_or_else(PoisonError::into_inner);
    let id = ConnectRequestId {
        connector: cx.instance().self_addr().clone(),
        number: *last + 1,
    };
    let request = request(id.clone())?;
    *last = id.number;
    port.post(cx, request);
    Some(id)
}

/// How [`connect`] uses the time left before its deadline to decide how long
/// to ask the rendezvous to hold an unmatched request (RDV-11). The protocol
/// chooses the policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitPolicy {
    /// The longest time to ask the rendezvous to hold a request. A
    /// rendezvous state for the protocol takes it as its wait limit when it
    /// is created (RDV-5).
    pub max_wait: Duration,
    /// The time kept back for the reply, or half the time left when that is
    /// smaller.
    pub reply_margin: Duration,
}

impl WaitPolicy {
    /// When sending a request, ask the rendezvous to hold it for the full
    /// time remaining before the caller's deadline.
    pub const WHOLE_DEADLINE: Self = Self {
        max_wait: Duration::MAX,
        reply_margin: Duration::ZERO,
    };

    /// Read the current settings. [`RENDEZVOUS_MAX_WAIT`] caps how long
    /// `connect` asks the rendezvous to hold a request.
    /// [`RENDEZVOUS_REPLY_MARGIN`] caps how much time `connect` reserves
    /// for the reply.
    pub fn configured() -> Self {
        Self {
            max_wait: global::get(RENDEZVOUS_MAX_WAIT),
            reply_margin: global::get(RENDEZVOUS_REPLY_MARGIN),
        }
    }

    /// How long to ask the rendezvous to hold the request given `left`.
    /// Returns `None` when the caller has no time left (RDV-11).
    fn request_wait(&self, left: Duration) -> Option<Duration> {
        let wait = left - self.reply_margin.min(left / 2);
        (!wait.is_zero()).then(|| wait.min(self.max_wait))
    }
}

/// Why a connection failed.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// The rendezvous refused the request; no offer was spent.
    #[error("connection rejected: {reason}")]
    Rejected {
        /// Concise lowercase reason.
        reason: String,
    },
    /// The request's wait ended at the rendezvous before an offer it could take.
    #[error("connection expired before an offer was available")]
    Expired,
    /// No reply arrived by the deadline. A posted request was cancelled.
    #[error("no reply from the rendezvous by the deadline")]
    TimedOut,
    /// A value could not be encoded or decoded.
    #[error(transparent)]
    Value(#[from] wirevalue::Error),
    /// The reply port failed. `connect` posted a cancellation.
    #[error("reply port failed: {0}")]
    Receive(anyhow::Error),
}

/// The caller of `accept` and the rendezvous actor run in the same OS
/// process. `accept` uses the actor's [`ActorHandle`] to queue the offer in
/// its mailbox over an in-process channel (the
/// [`Message`](hyperactor::mailbox::Message) bounds suffice).
///
/// The rendezvous keeps the offer until a matching request takes it or the
/// rendezvous closes.
pub struct Offer<P: RendezvousProtocol> {
    /// The server's value in typed form, for `P::check` to inspect.
    offered: P::Provides,
    /// The offered value, encoded when `accept` builds the offer so it can
    /// return an encoding error before queuing it. On a match, the
    /// rendezvous sends this value to the connector.
    value: wirevalue::Any,
    /// The result port supplied to `accept`. The rendezvous sends
    /// `Accepted::Paired` with the connector's value on a match, or
    /// `Accepted::Failed` if the rendezvous closes with the offer still queued
    /// or handles the offer after closing (RDV-7).
    result: PortRef<Accepted<P::InExchangeFor>>,
}

/// A decoded connection request to check against an offer. The rendezvous
/// queues it if an offer is unavailable.
struct Queued<P: RendezvousProtocol> {
    /// Identifies the request for cancellation and duplicate detection.
    id: ConnectRequestId,
    /// The connector's decoded value. `P::check` inspects it, and a match
    /// sends it to the result port supplied to `accept`.
    connector_value: P::InExchangeFor,
    /// The rendezvous's deadline for this request while it waits in the queue.
    deadline: Instant,
    /// The connector's one-shot port for the rendezvous's reply.
    reply: OncePortRef<ConnectReply>,
}

/// When the rendezvous state queues a request, it uses `post_at` to
/// schedule this message on the actor that holds the state at the request's
/// deadline. If the request is still queued when the actor handles the
/// message, it removes the request and replies with [`ConnectReply::Expired`].
pub struct Expire(
    /// The ID of the request to expire if it is still queued.
    ConnectRequestId,
);

/// What a rendezvous remembers about one connector (RDV-3).
#[derive(Default)]
struct Connector {
    /// Numbers of this connector's queued requests.
    queued: BTreeSet<u64>,
    /// The highest number answered, cancelled or refused.
    finished: u64,
}

/// Holds pending offers and connection requests. Before pairing an offer
/// from [`Offers::accept`] with a request from [`connect`], it checks the
/// exchange with `P::check`. On a match, each side receives the value the
/// other side supplied.
///
/// [`open`] starts a dedicated rendezvous actor to hold this state.
/// An existing actor can use [`RendezvousState::open`] to get the state
/// and an [`Offers`] handle. The actor passes each [`RendezvousRequest`],
/// [`Offer`] and [`Expire`] it receives to the state. RDV-1 to RDV-6 and
/// RDV-8 hold whichever actor receives the messages.
///
/// RDV-7 happens at [`RendezvousState::close`]. A hosting actor's mailbox can
/// still accept messages after the state closes. [`Offers::accept`] checks the
/// shared `open` flag to refuse an offer before posting it (RDV-10).
pub struct RendezvousState<P: RendezvousProtocol> {
    /// The largest wait a connection request can ask for: the maximum wait
    /// of `P`'s wait policy when the state was created. It is read once, not
    /// per request, so a settings change after that leaves the limit of a
    /// rendezvous already open unchanged, as for its queue limit.
    max_wait: Duration,
    /// The most requests that can wait for an offer, set by whoever opens the
    /// state.
    max_queued: usize,
    /// Pending offers in arrival order. The front offer is the next one
    /// considered for a match.
    offers: VecDeque<Offer<P>>,
    /// Decoded connection requests waiting for an offer, in arrival order.
    queue: VecDeque<Queued<P>>,
    /// Queued numbers and the highest finished number for each connector
    /// address, used to recognize duplicate and stale requests.
    ///
    /// Records are never removed. RDV-3 refuses a stale repeat however late
    /// it arrives, so a connector's highest finished number must outlive its
    /// requests. Forgetting it after a retention period would let a delayed
    /// repeat look new and spend a second offer. The cost is one small
    /// record per distinct connector address the rendezvous handles while
    /// open. A closed rendezvous spends no offer, so it records nothing new.
    connectors: BTreeMap<ActorAddr, Connector>,
    /// The state's `Offers` handle holds a clone of this `Arc`.
    /// `Offers::accept` holds the lock while checking the flag and posting an
    /// offer. `RendezvousState::close` clears the flag under the same lock.
    open: Arc<Mutex<bool>>,
    /// Why it closed, once it has. Later requests are refused, and later
    /// offers failed, with this reason.
    closed: Option<String>,
}

impl<P: RendezvousProtocol> RendezvousState<P> {
    /// Create rendezvous state for the actor named by `host` and a handle
    /// that posts offers to that actor. The state uses `P`'s maximum wait
    /// and the given queue limit (RDV-5).
    pub fn open<A: Handler<Offer<P>>>(
        host: ActorHandle<A>,
        max_queued: usize,
    ) -> (Self, Offers<P, A>) {
        let state = Self::new(max_queued);
        let offers = Offers::new(host, Arc::clone(&state.open));
        (state, offers)
    }

    /// Create empty rendezvous state with `P`'s maximum wait and the given
    /// queue limit. Its open flag is shared with the offer handle.
    fn new(max_queued: usize) -> Self {
        Self {
            max_wait: P::wait_policy().max_wait,
            max_queued,
            offers: VecDeque::new(),
            queue: VecDeque::new(),
            connectors: BTreeMap::new(),
            open: Arc::new(Mutex::new(true)),
            closed: None,
        }
    }

    /// Remove the request number from the connector's set of queued numbers
    /// and update its highest finished number (RDV-3).
    ///
    /// The rendezvous handles one message at a time and has exclusive
    /// access to these records through `&mut self`.
    fn finish(&mut self, id: &ConnectRequestId) {
        let connector = self.connectors.entry(id.connector.clone()).or_default();
        connector.queued.remove(&id.number);
        connector.finished = connector.finished.max(id.number);
    }

    fn reply(cx: &impl context::Actor, mut port: OncePortRef<ConnectReply>, reply: ConnectReply) {
        // RDV-8: a departed connector must not fault the rendezvous.
        port.return_undeliverable(false);
        port.post(cx, reply);
    }

    /// Send an encoded offer outcome to the result port passed to `accept`.
    fn report(
        cx: &impl context::Actor,
        mut result: PortRef<Accepted<P::InExchangeFor>>,
        accepted: wirevalue::Any,
    ) {
        // RDV-8: a closed result port must not fault the rendezvous.
        result.return_undeliverable(false);
        result.post_serialized(cx, Default::default(), accepted);
    }

    /// Finish the request and reply with its rejection reason. Any pending
    /// offer stays available for another request.
    fn reject(
        &mut self,
        cx: &impl context::Actor,
        id: &ConnectRequestId,
        reply: OncePortRef<ConnectReply>,
        reason: String,
    ) {
        self.finish(id);
        Self::reply(cx, reply, ConnectReply::Rejected { reason });
    }

    /// Spend the front offer and post the prepared replies (RDV-1).
    fn commit(
        &mut self,
        cx: &impl context::Actor,
        id: &ConnectRequestId,
        reply: OncePortRef<ConnectReply>,
        accepted: wirevalue::Any,
    ) {
        let Offer { value, result, .. } = self
            .offers
            .pop_front()
            .expect("commit requires a pending offer");
        self.finish(id);
        Self::reply(cx, reply, ConnectReply::Paired { value });
        Self::report(cx, result, accepted);
    }

    /// Finish a request whose wait ended and notify the connector (RDV-4).
    fn expire(
        &mut self,
        cx: &impl context::Actor,
        id: &ConnectRequestId,
        reply: OncePortRef<ConnectReply>,
    ) {
        self.finish(id);
        Self::reply(cx, reply, ConnectReply::Expired);
    }

    /// Check the oldest offer against a request. Return whether it was spent.
    fn try_pair(&mut self, cx: &impl context::Actor, request: Queued<P>) -> bool {
        if Instant::now() >= request.deadline {
            self.expire(cx, &request.id, request.reply);
            return false;
        }
        let offer = self
            .offers
            .front()
            .expect("pairing requires a pending offer");
        // RDV-2: Prepare the server's result before spending the offer.
        let outcome = match P::check(&offer.offered, &request.connector_value) {
            Ok(()) => wirevalue::Any::serialize(&Accepted::Paired {
                peer: request.connector_value,
            })
            .map_err(|error| {
                format!("connector value could not be encoded for the server: {error}")
            }),
            Err(rejection) => Err(rejection.reason),
        };
        // RDV-4: The wait can end during the check or result encoding.
        if Instant::now() >= request.deadline {
            self.expire(cx, &request.id, request.reply);
            return false;
        }
        match outcome {
            Ok(accepted) => {
                self.commit(cx, &request.id, request.reply, accepted);
                true
            }
            Err(reason) => {
                self.reject(cx, &request.id, request.reply, reason);
                false
            }
        }
    }

    /// Pair queued requests, oldest first, with the front offer until one
    /// commits or none is left. A request past its deadline expires instead
    /// (RDV-4); one that fails the check is rejected (RDV-2).
    fn pair(&mut self, cx: &impl context::Actor) {
        while !self.offers.is_empty()
            && let Some(request) = self.queue.pop_front()
        {
            if self.try_pair(cx, request) {
                return;
            }
        }
    }

    /// Process the `Connect` case of [`Self::handle_request`].
    /// Check the request, then try the oldest offer or queue the request to
    /// wait for an offer.
    fn handle_connect<A: Handler<Expire>>(&mut self, cx: &Context<'_, A>, connect: ConnectRequest) {
        let arrived = Instant::now();
        let ConnectRequest {
            id,
            protocol,
            value,
            wait,
            reply: connector_reply_port,
        } = connect;
        // RDV-3: duplicates of a queued request are ignored, and anything at
        // or below the connector's finished number is stale.
        let connector = self.connectors.entry(id.connector.clone()).or_default();
        if connector.queued.contains(&id.number) {
            return;
        }
        if id.number <= connector.finished {
            Self::reply(
                cx,
                connector_reply_port,
                ConnectReply::Rejected {
                    reason: "stale request".to_string(),
                },
            );
            return;
        }

        // RDV-5.
        if wait > self.max_wait {
            let reason = format!("wait {wait:?} exceeds the maximum {:?}", self.max_wait);
            return self.reject(cx, &id, connector_reply_port, reason);
        }
        let Some(deadline) = arrived.checked_add(wait) else {
            let reason = format!("wait {wait:?} is too long to schedule");
            return self.reject(cx, &id, connector_reply_port, reason);
        };

        // RDV-2: The server chooses its protocol at `open`. A connector in
        // another process chooses its own protocol at `connect`. `connect`
        // uses the same request and reply types for every protocol, so the
        // rendezvous can reject a mismatch before decoding the connector's
        // value as `P::InExchangeFor`.
        let expected_protocol = P::typename();
        if protocol != expected_protocol {
            let reason = format!("protocol mismatch: expected {expected_protocol}, got {protocol}");
            return self.reject(cx, &id, connector_reply_port, reason);
        }
        let connector_value: P::InExchangeFor = match value.deserialized() {
            Ok(connector_value) => connector_value,
            Err(err) => {
                let reason = format!("request value could not be decoded: {err}");
                return self.reject(cx, &id, connector_reply_port, reason);
            }
        };

        let request = Queued {
            id,
            connector_value,
            deadline,
            reply: connector_reply_port,
        };

        // With an offer ready, skip the waiting queue and check the oldest
        // offer now. The `Queued` value carries the request fields straight
        // to `try_pair`, which records the request as finished.
        if !self.offers.is_empty() {
            self.try_pair(cx, request);
            return;
        }

        // RDV-5: A request waiting for an offer needs room in the queue.
        if self.queue.len() >= self.max_queued {
            return self.reject(
                cx,
                &request.id,
                request.reply,
                "request queue is full".to_string(),
            );
        }

        // Track the queued number in this connector's record so a second
        // copy of the same request can be ignored.
        connector.queued.insert(request.id.number);

        // Schedule expiry and put the full request in the queue for matching.
        cx.post_at(cx, Expire(request.id.clone()), request.deadline);
        self.queue.push_back(request);
    }

    /// Process the `CancelConnect` case of [`Self::handle_request`].
    ///
    /// RDV-4: withdraw a queued request, or, while the state is open, mark an
    /// unseen number finished so its request is refused if it arrives. After
    /// the commit this does nothing.
    fn handle_cancel(&mut self, id: ConnectRequestId) {
        if let Some(index) = self.queue.iter().position(|queued| queued.id == id) {
            self.queue.remove(index);
        }
        if self.closed.is_none() {
            self.finish(&id);
        }
    }

    /// Dispatch connection requests and cancellations received on the
    /// rendezvous's request port. Once the state has closed, a connection
    /// request is refused with the close's reason, and neither it nor a
    /// cancellation is recorded.
    pub fn handle_request<A: Handler<Expire>>(
        &mut self,
        cx: &Context<'_, A>,
        request: RendezvousRequest,
    ) {
        match request {
            RendezvousRequest::Connect(connect) => match &self.closed {
                Some(reason) => {
                    let ConnectRequest { reply, .. } = *connect;
                    let reason = reason.clone();
                    Self::reply(cx, reply, ConnectReply::Rejected { reason });
                }
                None => self.handle_connect(cx, *connect),
            },
            RendezvousRequest::CancelConnect { id } => self.handle_cancel(id),
        }
    }

    /// Add the offer posted by `accept`, then try to match the oldest offer
    /// with a waiting request. An offer that arrives after the state has
    /// closed fails with the close's reason (RDV-7).
    pub fn handle_offer(
        &mut self,
        cx: &impl context::Actor,
        offer: Offer<P>,
    ) -> Result<(), wirevalue::Error> {
        let Some(reason) = &self.closed else {
            self.offers.push_back(offer);
            self.pair(cx);
            return Ok(());
        };
        Self::report(cx, offer.result, Self::failure(reason)?);
        Ok(())
    }

    /// RDV-4: expire the request if it is still queued.
    pub fn handle_expire(&mut self, cx: &impl context::Actor, expire: Expire) {
        let Expire(id) = expire;
        let Some(index) = self.queue.iter().position(|queued| queued.id == id) else {
            return;
        };
        let queued = self.queue.remove(index).expect("index is in range");
        self.expire(cx, &queued.id, queued.reply);
    }

    /// Close the state. `accept` stops posting offers, and later requests are
    /// refused and later offers failed with `reason`. Closing it again does
    /// nothing.
    ///
    /// RDV-7: Post failure to the result port of each queued offer, and
    /// reject each queued request so its connector doesn't wait out its
    /// deadline. Both carry `reason`.
    pub fn close(&mut self, cx: &impl context::Actor, reason: &str) -> anyhow::Result<()> {
        if self.closed.is_some() {
            return Ok(());
        }
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = false;
        self.closed = Some(reason.to_string());
        let failure = Self::failure(reason)?;
        for offer in self.offers.drain(..) {
            Self::report(cx, offer.result, failure.clone());
        }
        for request in self.queue.drain(..) {
            let reason = reason.to_string();
            Self::reply(cx, request.reply, ConnectReply::Rejected { reason });
        }
        Ok(())
    }

    /// An offer's encoded failure, with `reason`.
    fn failure(reason: &str) -> Result<wirevalue::Any, wirevalue::Error> {
        wirevalue::Any::serialize(&Accepted::<P::InExchangeFor>::Failed {
            reason: reason.to_string(),
        })
    }
}

/// The rendezvous actor started by [`open`]. It hosts a [`RendezvousState`]
/// with the configured queue limit and `P`'s wait limit.
struct Rendezvous<P: RendezvousProtocol> {
    /// The offers, waiting requests and connector records it matches.
    state: RendezvousState<P>,
}

#[async_trait]
impl<P: RendezvousProtocol> Actor for Rendezvous<P> {
    /// RDV-7: Post failure to the result port of each queued offer, and
    /// reject each queued request so its connector doesn't wait out its
    /// deadline.
    async fn cleanup(
        &mut self,
        this: &Instance<Self>,
        _err: Option<&ActorError>,
    ) -> anyhow::Result<()> {
        self.state.close(this, "rendezvous stopped")
    }
}

#[async_trait]
impl<P: RendezvousProtocol> Handler<RendezvousRequest> for Rendezvous<P> {
    /// Dispatch connection requests and cancellations received on the
    /// rendezvous's request port.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        request: RendezvousRequest,
    ) -> anyhow::Result<()> {
        self.state.handle_request(cx, request);
        Ok(())
    }
}

#[async_trait]
impl<P: RendezvousProtocol> Handler<Offer<P>> for Rendezvous<P> {
    /// Add the offer posted by `accept`, then try to match the oldest offer
    /// with a waiting request.
    async fn handle(&mut self, cx: &Context<Self>, offer: Offer<P>) -> anyhow::Result<()> {
        self.state.handle_offer(cx, offer)?;
        Ok(())
    }
}

#[async_trait]
impl<P: RendezvousProtocol> Handler<Expire> for Rendezvous<P> {
    /// RDV-4: expire the request if it is still queued.
    async fn handle(&mut self, cx: &Context<Self>, expire: Expire) -> anyhow::Result<()> {
        self.state.handle_expire(cx, expire);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::panic::AssertUnwindSafe;

    use hyperactor::Client;
    use hyperactor::PortHandle;
    use hyperactor::Proc;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::channel::ChannelTransport;
    use hyperactor::channel::TcpMode;
    use hyperactor::mailbox::OncePortReceiver;
    use hyperactor::mailbox::PortReceiver;

    use super::*;

    // Rendezvous invariant coverage:
    // - RDV-1: test_connect_takes_a_posted_offer,
    //   test_connect_waits_for_a_later_offer, test_each_accept_admits_one_connector.
    // - RDV-2: test_a_failed_check_keeps_the_offer,
    //   test_another_protocol_is_rejected_and_the_offer_kept,
    //   test_an_undecodable_value_is_rejected,
    //   test_a_value_that_cannot_be_encoded_for_the_server_keeps_the_offer.
    // - RDV-3: test_a_duplicate_request_spends_one_offer,
    //   test_a_repeat_of_a_committed_request_is_stale,
    //   test_a_closed_hosted_rendezvous_records_no_connector.
    // - RDV-4: test_a_request_expires_without_an_offer,
    //   test_an_expired_request_leaves_a_ready_offer,
    //   test_connect_reports_the_rendezvous_expiry,
    //   test_a_cancelled_request_spends_nothing,
    //   test_a_dropped_connect_spends_nothing,
    //   test_a_connect_dropped_outside_its_runtime_still_withdraws,
    //   test_a_cancel_before_its_request_refuses_it,
    //   test_a_cancel_after_the_commit_is_not_rolled_back,
    //   test_a_closed_hosted_rendezvous_records_no_connector.
    // - RDV-5: test_a_full_queue_rejects_the_next_request,
    //   test_connect_refuses_an_invalid_wait,
    //   test_the_rendezvous_enforces_its_configured_wait,
    //   test_a_wait_too_long_to_schedule_is_rejected.
    // - RDV-6: test_concurrent_requests_from_one_instance_both_pair,
    //   test_a_panic_under_the_number_lock_does_not_break_connect.
    // - RDV-7: test_an_owner_that_stops_fails_its_offers,
    //   test_stopping_rejects_queued_requests,
    //   test_closing_a_hosted_rendezvous_fails_its_queued_offer,
    //   test_an_offer_handled_after_a_hosted_close_fails.
    // - RDV-8: test_an_owner_that_stops_fails_its_offers (the connector side),
    //   test_a_departed_connector_does_not_fault_the_rendezvous.
    // - RDV-9: test_addresses_round_trip, test_unusable_addresses_are_refused,
    //   test_open_refuses_a_bind_only_location.
    // - RDV-10: test_accept_reports_a_stopped_rendezvous,
    //   test_an_offer_that_cannot_be_encoded_is_not_posted,
    //   test_an_offer_handled_after_a_hosted_close_fails,
    //   test_accept_reports_a_stopped_host_that_never_closed,
    //   test_close_does_not_wait_for_an_offer_being_encoded,
    //   test_accept_after_close_encodes_nothing.
    // - The protocol is open to caller-written rendezvous:
    //   test_a_caller_written_rendezvous_answers_connect.

    const WAIT: Duration = Duration::from_secs(10);

    fn deadline() -> Instant {
        Instant::now() + WAIT
    }
    /// How long a test watches for a message that must not arrive.
    const QUIET: Duration = Duration::from_millis(300);

    /// Offers a `String`; a connector sends a `String`, and "wrong" fails the
    /// check.
    #[derive(Named)]
    struct TestProtocol;

    impl RendezvousProtocol for TestProtocol {
        type Provides = String;
        type InExchangeFor = String;

        fn check(_offered: &String, connector_value: &String) -> Result<(), PairingRejection> {
            if connector_value == "wrong" {
                return Err(PairingRejection::new("wrong request"));
            }
            Ok(())
        }
    }

    struct Fixture {
        proc: Proc,
        owner: Client,
        acceptor: Acceptor<TestProtocol>,
        accepted: PortHandle<Accepted<String>>,
        accepted_rx: PortReceiver<Accepted<String>>,
    }

    impl Fixture {
        fn new() -> Self {
            let _config = global::lock();
            Self::open()
        }

        fn open() -> Self {
            let proc = Proc::isolated();
            let owner = proc.client("owner");
            let acceptor = open::<TestProtocol>(&owner).unwrap();
            let (accepted, accepted_rx) = owner.open_port::<Accepted<String>>();
            Self {
                proc,
                owner,
                acceptor,
                accepted,
                accepted_rx,
            }
        }

        fn accept(&self, offered: &str) {
            self.acceptor
                .accept(&self.owner, offered.to_string(), self.accepted.bind())
                .unwrap();
        }

        async fn connect(
            &self,
            cx: &Client,
            connector_value: &str,
        ) -> Result<String, ConnectError> {
            connect::<TestProtocol>(
                cx,
                self.acceptor.address(),
                connector_value.to_string(),
                deadline(),
            )
            .await
        }

        /// The rendezvous port for tests that post messages directly.
        fn request_port(&self) -> PortRef<RendezvousRequest> {
            let rendezvous_ref = self.acceptor.address().rendezvous();
            rendezvous_ref.port::<RendezvousRequest>()
        }

        /// Post a request with a chosen id, bypassing [`connect`].
        fn post(
            &self,
            cx: &Client,
            number: u64,
            protocol: &str,
            wait: Duration,
        ) -> OncePortReceiver<ConnectReply> {
            let (reply, reply_rx) = cx.open_once_port::<ConnectReply>();
            self.request_port().post(
                cx,
                RendezvousRequest::Connect(Box::new(ConnectRequest {
                    id: id(cx, number),
                    protocol: protocol.to_string(),
                    value: wirevalue::Any::serialize(&"peer".to_string()).unwrap(),
                    wait,
                    reply: reply.bind(),
                })),
            );
            reply_rx
        }

        fn cancel(&self, cx: &Client, number: u64) {
            self.request_port()
                .post(cx, RendezvousRequest::CancelConnect { id: id(cx, number) });
        }

        async fn next_accepted(&mut self) -> Accepted<String> {
            tokio::time::timeout(WAIT, self.accepted_rx.recv())
                .await
                .unwrap()
                .unwrap()
        }

        async fn assert_no_pairing(&mut self) {
            assert!(
                tokio::time::timeout(QUIET, self.accepted_rx.recv())
                    .await
                    .is_err(),
                "no offer should have been taken"
            );
        }
    }

    fn id(cx: &Client, number: u64) -> ConnectRequestId {
        ConnectRequestId {
            connector: cx.self_addr().clone(),
            number,
        }
    }

    fn protocol() -> &'static str {
        TestProtocol::typename()
    }

    async fn recv(reply_rx: OncePortReceiver<ConnectReply>) -> ConnectReply {
        tokio::time::timeout(WAIT, reply_rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    fn assert_rejected(reply: ConnectReply, expected: &str) {
        match reply {
            ConnectReply::Rejected { reason } => {
                assert!(reason.contains(expected), "unexpected reason: {reason}")
            }
            other => panic!("expected a rejection containing {expected:?}, got {other:?}"),
        }
    }

    fn paired(peer: &str) -> Accepted<String> {
        Accepted::Paired {
            peer: peer.to_string(),
        }
    }

    /// Upholds RDV-1.
    ///
    /// An offer posted first pairs with the next connector.
    #[tokio::test]
    async fn test_connect_takes_a_posted_offer() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("offer");

        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-1.
    ///
    /// A connector that arrives first waits for an offer.
    #[tokio::test]
    async fn test_connect_waits_for_a_later_offer() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");

        let (result, ()) = tokio::join!(f.connect(&connector, "peer"), async {
            tokio::time::sleep(QUIET).await;
            f.accept("offer");
        });

        assert_eq!(result.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-1.
    ///
    /// Each accept admits one connector; accepting again admits another.
    #[tokio::test]
    async fn test_each_accept_admits_one_connector() {
        let mut f = Fixture::new();
        let first = f.proc.client("first");
        let second = f.proc.client("second");
        let raw = f.proc.client("raw");
        f.accept("one");

        assert_eq!(f.connect(&first, "first").await.unwrap(), "one");
        assert_eq!(f.next_accepted().await, paired("first"));
        let reply_rx = f.post(&raw, 1, protocol(), QUIET);
        assert!(matches!(recv(reply_rx).await, ConnectReply::Expired));

        f.accept("two");
        assert_eq!(f.connect(&second, "second").await.unwrap(), "two");
        assert_eq!(f.next_accepted().await, paired("second"));
    }

    /// Upholds RDV-2.
    ///
    /// A request failing the protocol's check is rejected, and the same
    /// offer pairs with the next request.
    #[tokio::test]
    async fn test_a_failed_check_keeps_the_offer() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("offer");

        match f.connect(&connector, "wrong").await {
            Err(ConnectError::Rejected { reason }) => assert_eq!(reason, "wrong request"),
            other => panic!("expected a rejection, got {other:?}"),
        }
        f.assert_no_pairing().await;
        assert_eq!(f.connect(&connector, "right").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("right"));
    }

    /// Upholds RDV-2.
    ///
    /// A request for another protocol is rejected, and a later matching
    /// request takes the same offer.
    #[tokio::test]
    async fn test_another_protocol_is_rejected_and_the_offer_kept() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        let other = f.proc.client("other");
        f.accept("offer");

        let reply_rx = f.post(&other, 1, "some::other::Protocol", WAIT);
        assert_rejected(recv(reply_rx).await, "protocol mismatch");
        f.assert_no_pairing().await;

        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-2.
    ///
    /// A value that doesn't decode as the protocol's request is rejected.
    #[tokio::test]
    async fn test_an_undecodable_value_is_rejected() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("offer");

        let (reply, reply_rx) = connector.open_once_port::<ConnectReply>();
        f.request_port().post(
            &connector,
            RendezvousRequest::Connect(Box::new(ConnectRequest {
                id: id(&connector, 1),
                protocol: protocol().to_string(),
                value: wirevalue::Any::serialize(&7u64).unwrap(),
                wait: WAIT,
                reply: reply.bind(),
            })),
        );
        assert_rejected(recv(reply_rx).await, "could not be decoded");
        f.assert_no_pairing().await;
    }

    /// A value that encodes only when `can_encode` is set. It decodes with
    /// `can_encode` set unless its byte is 0, so a zero byte decodes but
    /// can't be encoded again.
    #[derive(Debug, Named)]
    struct ReencodeValue {
        byte: u8,
        can_encode: bool,
    }

    impl Serialize for ReencodeValue {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if !self.can_encode {
                return Err(serde::ser::Error::custom("test encoding failure"));
            }
            serializer.serialize_u8(self.byte)
        }
    }

    impl<'de> Deserialize<'de> for ReencodeValue {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let byte = u8::deserialize(deserializer)?;
            Ok(Self {
                byte,
                can_encode: byte != 0,
            })
        }
    }

    /// Upholds RDV-2.
    ///
    /// A value that decodes but fails to encode for the server leaves the
    /// offer available for a later request.
    #[tokio::test]
    async fn test_a_value_that_cannot_be_encoded_for_the_server_keeps_the_offer() {
        #[derive(Named)]
        struct ReencodeProtocol;

        impl RendezvousProtocol for ReencodeProtocol {
            type Provides = String;
            type InExchangeFor = ReencodeValue;
        }

        let proc = Proc::isolated();
        let owner = proc.client("owner");
        let (result, mut result_rx) = owner.open_port::<Accepted<ReencodeValue>>();
        let acceptor = open::<ReencodeProtocol>(&owner).unwrap();
        acceptor
            .accept(&owner, "offer".to_string(), result.bind())
            .unwrap();

        let connect_value = |byte| {
            connect::<ReencodeProtocol>(
                &owner,
                acceptor.address(),
                ReencodeValue {
                    byte,
                    can_encode: true,
                },
                deadline(),
            )
        };
        assert!(matches!(
            connect_value(0).await,
            Err(ConnectError::Rejected { reason }) if reason.contains("test encoding failure")
        ));
        assert_eq!(connect_value(1).await.unwrap(), "offer");
        let accepted = tokio::time::timeout(WAIT, result_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(accepted, Accepted::Paired { peer } if peer.byte == 1));
    }

    /// Upholds RDV-3.
    ///
    /// A duplicate of a queued request is ignored, so it spends no
    /// second offer.
    #[tokio::test]
    async fn test_a_duplicate_request_spends_one_offer() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");
        let first_rx = f.post(&raw, 1, protocol(), WAIT);
        let duplicate_rx = f.post(&raw, 1, protocol(), WAIT);

        f.accept("one");
        f.accept("two");
        assert!(matches!(recv(first_rx).await, ConnectReply::Paired { .. }));
        assert_eq!(f.next_accepted().await, paired("peer"));
        f.assert_no_pairing().await;
        assert!(
            tokio::time::timeout(QUIET, duplicate_rx.recv())
                .await
                .is_err(),
            "a duplicate gets no reply"
        );

        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "two");
    }

    /// Upholds RDV-3.
    ///
    /// A committed request posted again, long after its wait, is
    /// refused as stale and spends nothing.
    #[tokio::test]
    async fn test_a_repeat_of_a_committed_request_is_stale() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");
        let first_rx = f.post(&raw, 1, protocol(), QUIET);
        f.accept("one");
        assert!(matches!(recv(first_rx).await, ConnectReply::Paired { .. }));
        assert_eq!(f.next_accepted().await, paired("peer"));

        tokio::time::sleep(QUIET * 2).await;
        f.accept("two");
        let repeat_rx = f.post(&raw, 1, protocol(), QUIET);
        assert_rejected(recv(repeat_rx).await, "stale");
        f.assert_no_pairing().await;

        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "two");
    }

    /// Upholds RDV-4.
    ///
    /// A request whose wait ends with no offer gets `Expired` from the
    /// rendezvous's timer and spends nothing.
    #[tokio::test]
    async fn test_a_request_expires_without_an_offer() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");

        let reply_rx = f.post(&raw, 1, protocol(), Duration::from_millis(100));
        assert!(matches!(recv(reply_rx).await, ConnectReply::Expired));

        f.accept("offer");
        f.assert_no_pairing().await;
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
    }

    /// Upholds RDV-4.
    ///
    /// A request whose wait already ended leaves a ready offer available.
    #[tokio::test]
    async fn test_an_expired_request_leaves_a_ready_offer() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("offer");

        // The protocol rejects "wrong" only after checking a ready offer.
        assert!(matches!(
            f.connect(&connector, "wrong").await,
            Err(ConnectError::Rejected { reason }) if reason == "wrong request"
        ));
        let raw = f.proc.client("raw");
        let expired = f.post(&raw, 1, protocol(), Duration::ZERO);
        assert!(matches!(recv(expired).await, ConnectReply::Expired));
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-4.
    ///
    /// With no offer, `connect` returns the rendezvous's `Expired` answer
    /// instead of timing out on its own.
    #[tokio::test]
    async fn test_connect_reports_the_rendezvous_expiry() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        let config = global::lock();
        let _margin = config.override_key(RENDEZVOUS_REPLY_MARGIN, Duration::from_secs(1));
        let deadline = Instant::now() + Duration::from_millis(1100);

        let result = connect::<TestProtocol>(
            &connector,
            f.acceptor.address(),
            "peer".to_string(),
            deadline,
        )
        .await;
        assert!(
            matches!(result, Err(ConnectError::Expired)),
            "got {result:?}"
        );
        f.assert_no_pairing().await;
    }

    /// Upholds RDV-4.
    ///
    /// A cancelled queued request takes no later offer.
    #[tokio::test]
    async fn test_a_cancelled_request_spends_nothing() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");
        let reply_rx = f.post(&raw, 1, protocol(), WAIT);
        f.cancel(&raw, 1);

        f.accept("offer");
        f.assert_no_pairing().await;
        assert!(
            tokio::time::timeout(QUIET, reply_rx.recv()).await.is_err(),
            "a cancelled request gets no pairing"
        );
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
    }

    /// Upholds RDV-4.
    ///
    /// Dropping a `connect` future after it sends its request withdraws the
    /// request, so the next offer goes to a connector that is still waiting.
    #[tokio::test]
    async fn test_a_dropped_connect_spends_nothing() {
        let mut f = Fixture::new();
        let dropped = f.proc.client("dropped");
        let connector = f.proc.client("connector");

        // The first poll sends the request. The outer timeout then drops the
        // future while the request waits for an offer.
        let abandoned = tokio::time::timeout(QUIET, f.connect(&dropped, "dropped")).await;
        assert!(abandoned.is_err(), "no offer was posted yet");

        f.accept("offer");
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-4.
    ///
    /// A pending `connect` dropped outside any runtime still posts its
    /// cancel, even when posting has to open a new connection.
    #[test]
    fn test_a_connect_dropped_outside_its_runtime_still_withdraws() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Nothing accepts on this listener until the end. It holds the port,
        // so the cancel goes to an address this proc has never dialed.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let location = format!("tcp://{}", listener.local_addr().unwrap());
        let (proc, connector, port) = {
            let _entered = runtime.enter();
            let proc = Proc::direct(
                ChannelAddr::any(ChannelTransport::Tcp(TcpMode::Localhost)),
                "connector".to_string(),
            )
            .unwrap();
            let connector = proc.client("connector");
            let address = RendezvousAddr::try_from(actor_at(&location)).unwrap();
            let mut port = address.rendezvous().port::<RendezvousRequest>();
            port.return_undeliverable(false);
            (proc, connector, port)
        };

        assert!(
            Handle::try_current().is_err(),
            "the guard drops outside any runtime"
        );
        drop(Withdraw {
            cx: &connector,
            port: &port,
            id: Some(id(&connector, 1)),
            runtime: Some(runtime.handle().clone()),
        });

        // The cancel dialed the rendezvous's address on the captured runtime.
        listener.set_nonblocking(true).unwrap();
        let dialing = std::time::Instant::now();
        while listener.accept().is_err() {
            assert!(dialing.elapsed() < WAIT, "the cancel never dialed");
            std::thread::sleep(Duration::from_millis(10));
        }

        let _entered = runtime.enter();
        drop((port, connector, proc));
    }

    /// Upholds RDV-4.
    ///
    /// A cancel seen before its request makes the request stale.
    #[tokio::test]
    async fn test_a_cancel_before_its_request_refuses_it() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");
        f.accept("offer");

        f.cancel(&raw, 5);
        let reply_rx = f.post(&raw, 5, protocol(), WAIT);
        assert_rejected(recv(reply_rx).await, "stale");
        f.assert_no_pairing().await;

        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
    }

    /// Upholds RDV-4.
    ///
    /// A cancel after the commit undoes nothing: the offer stays spent
    /// and the server keeps its result.
    #[tokio::test]
    async fn test_a_cancel_after_the_commit_is_not_rolled_back() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let reply_rx = f.post(&raw, 1, protocol(), WAIT);
        f.accept("one");
        assert!(matches!(recv(reply_rx).await, ConnectReply::Paired { .. }));
        assert_eq!(f.next_accepted().await, paired("peer"));

        f.cancel(&raw, 1);
        let later_rx = f.post(&raw, 2, protocol(), QUIET);
        assert!(
            matches!(recv(later_rx).await, ConnectReply::Expired),
            "the spent offer was not restored"
        );
    }

    /// Upholds RDV-5.
    ///
    /// Requests fill the configured queue, and the next is rejected.
    #[tokio::test]
    async fn test_a_full_queue_rejects_the_next_request() {
        let f = {
            let config = global::lock();
            let _queue_limit = config.override_key(RENDEZVOUS_MAX_QUEUED, 2);
            Fixture::open()
        };
        let raw = f.proc.client("raw");
        let first = f.post(&raw, 1, protocol(), WAIT);
        let second = f.post(&raw, 2, protocol(), WAIT);

        let reply_rx = f.post(&raw, 3, protocol(), WAIT);
        assert_rejected(recv(reply_rx).await, "queue is full");

        for queued in [first, second] {
            f.accept("offer");
            assert!(matches!(recv(queued).await, ConnectReply::Paired { .. }));
        }
    }

    /// Upholds RDV-11.
    ///
    /// A `connect` first polled after its deadline returns `TimedOut` and
    /// spends nothing: the next connector takes the offer (RDV-11's no-post
    /// branch).
    #[tokio::test]
    async fn test_connect_posts_nothing_past_its_deadline() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("offer");

        let late = connect::<TestProtocol>(
            &connector,
            f.acceptor.address(),
            "late".to_string(),
            Instant::now(),
        );
        assert!(matches!(late.await, Err(ConnectError::TimedOut)));
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Upholds RDV-11.
    #[test]
    fn test_request_wait_fits_the_deadline() {
        let s = Duration::from_secs;
        let ms = Duration::from_millis;
        let policy = WaitPolicy {
            max_wait: s(600),
            reply_margin: s(5),
        };
        assert_eq!(policy.request_wait(s(10)), Some(s(5)));
        assert_eq!(policy.request_wait(s(4)), Some(s(2)));
        assert_eq!(policy.request_wait(s(1000)), Some(s(600)));
        assert_eq!(policy.request_wait(Duration::ZERO), None);
        // More time left never shortens the requested wait.
        let waits: Vec<_> = (1..=12_000)
            .map(|left| policy.request_wait(ms(left)).unwrap())
            .collect();
        assert!(waits.windows(2).all(|pair| pair[0] <= pair[1]));
        // With WHOLE_DEADLINE the request carries all the time left.
        let whole = WaitPolicy::WHOLE_DEADLINE;
        assert_eq!(whole.request_wait(s(10)), Some(s(10)));
        assert_eq!(whole.request_wait(s(1_000_000)), Some(s(1_000_000)));
        assert_eq!(whole.request_wait(Duration::ZERO), None);
    }

    /// Upholds RDV-5.
    ///
    /// The broker rejects a wait above its own limit and accepts a wait
    /// at that limit, even when the broker allows a wait longer than the default.
    #[tokio::test]
    async fn test_the_rendezvous_enforces_its_configured_wait() {
        let limit = Duration::from_secs(601);
        let f = {
            let config = global::lock();
            let _wait_limit = config.override_key(RENDEZVOUS_MAX_WAIT, limit);
            Fixture::open()
        };
        let raw = f.proc.client("raw");
        f.accept("offer");

        let over = f.post(&raw, 1, protocol(), limit + Duration::from_secs(1));
        assert_rejected(recv(over).await, "exceeds the maximum 601s");
        assert!(matches!(
            recv(f.post(&raw, 2, protocol(), limit)).await,
            ConnectReply::Paired { .. }
        ));
    }

    /// Upholds RDV-5.
    ///
    /// Even with a higher configured limit, a wait that cannot be
    /// represented as a deadline is rejected.
    #[tokio::test]
    async fn test_a_wait_too_long_to_schedule_is_rejected() {
        let mut f = {
            let config = global::lock();
            let _wait_limit = config.override_key(RENDEZVOUS_MAX_WAIT, Duration::MAX);
            Fixture::open()
        };
        let raw = f.proc.client("raw");
        let reply_rx = f.post(&raw, 1, protocol(), Duration::MAX);
        assert_rejected(recv(reply_rx).await, "too long to schedule");
        f.assert_no_pairing().await;
    }

    /// Upholds RDV-6.
    ///
    /// Two requests from one instance, started at once, both pair.
    /// The offers are posted first, so each request commits as it arrives: a
    /// lower number arriving after a higher one committed would be stale.
    /// This test drives both connection futures on one task.
    #[tokio::test]
    async fn test_concurrent_requests_from_one_instance_both_pair() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        f.accept("one");
        f.accept("two");

        let (first, second) = tokio::join!(
            f.connect(&connector, "first"),
            f.connect(&connector, "second"),
        );

        let mut offered = vec![first.unwrap(), second.unwrap()];
        offered.sort();
        assert_eq!(offered, ["one", "two"]);
        let mut peers = Vec::new();
        for _ in 0..2 {
            match f.next_accepted().await {
                Accepted::Paired { peer } => peers.push(peer),
                other => panic!("expected a pairing, got {other:?}"),
            }
        }
        peers.sort();
        assert_eq!(peers, ["first", "second"]);
    }

    /// Upholds RDV-10.
    ///
    /// Accepting through a rendezvous that has stopped returns a delivery
    /// error, instead of reporting an offer that nothing will answer.
    #[tokio::test]
    async fn test_accept_reports_a_stopped_rendezvous() {
        let f = Fixture::new();
        let rendezvous = f.acceptor.offers.handle.clone();
        rendezvous.stop("test").unwrap();
        tokio::time::timeout(WAIT, rendezvous).await.unwrap();

        let result = f
            .acceptor
            .accept(&f.owner, "offer".to_string(), f.accepted.bind());
        assert!(
            matches!(result, Err(AcceptError::Delivery(_))),
            "{result:?}"
        );
    }

    /// Upholds RDV-10.
    ///
    /// An offer whose value can't be encoded returns an encoding error and
    /// takes no place in the queue: the next connector gets the offer posted
    /// after it.
    #[tokio::test]
    async fn test_an_offer_that_cannot_be_encoded_is_not_posted() {
        #[derive(Named)]
        struct UnencodableOfferProtocol;

        impl RendezvousProtocol for UnencodableOfferProtocol {
            type Provides = ReencodeValue;
            type InExchangeFor = String;
        }

        let proc = Proc::isolated();
        let owner = proc.client("owner");
        let (result, _result_rx) = owner.open_port::<Accepted<String>>();
        let acceptor = open::<UnencodableOfferProtocol>(&owner).unwrap();

        let unencodable = acceptor.accept(
            &owner,
            ReencodeValue {
                byte: 1,
                can_encode: false,
            },
            result.bind(),
        );
        assert!(
            matches!(unencodable, Err(AcceptError::Encode(_))),
            "{unencodable:?}"
        );
        acceptor
            .accept(
                &owner,
                ReencodeValue {
                    byte: 2,
                    can_encode: true,
                },
                result.bind(),
            )
            .unwrap();
        let received = connect::<UnencodableOfferProtocol>(
            &owner,
            acceptor.address(),
            "peer".to_string(),
            deadline(),
        )
        .await
        .unwrap();
        assert_eq!(received.byte, 2);
    }

    /// Upholds RDV-6.
    ///
    /// A panic while building a request under the request-number lock
    /// poisons the lock. Later requests still get numbers and pair.
    #[tokio::test]
    async fn test_a_panic_under_the_number_lock_does_not_break_connect() {
        let mut f = Fixture::new();
        let connector = f.proc.client("connector");
        let port = f.request_port();

        let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
            post_numbered(&connector, &port, |_| -> Option<RendezvousRequest> {
                panic!("test panic while posting")
            })
        }));
        assert!(
            panicked.is_err(),
            "building the request panicked under the lock"
        );

        f.accept("offer");
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// Opens a rendezvous in `init`, posts one offer reporting to `accepted`, and reports
    /// the address.
    struct Owner {
        accepted: PortRef<Accepted<String>>,
        address: PortHandle<RendezvousAddr>,
        acceptor: Option<Acceptor<TestProtocol>>,
    }

    #[async_trait]
    impl Actor for Owner {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let acceptor = open::<TestProtocol>(this)?;
            acceptor.accept(this, "offer".to_string(), self.accepted.clone())?;
            // A protocol rejection proves the offer reached the actor and
            // leaves the offer queued for the shutdown check.
            assert!(matches!(
                connect::<TestProtocol>(this, acceptor.address(), "wrong".to_string(), deadline()).await,
                Err(ConnectError::Rejected { reason }) if reason == "wrong request"
            ));
            self.address.post(this, acceptor.address().clone());
            self.acceptor = Some(acceptor);
            Ok(())
        }
    }

    /// Upholds RDV-7 and RDV-8.
    ///
    /// An owner that stops fails its queued offers. A connector that gets
    /// there afterwards fails at its own deadline.
    #[tokio::test]
    async fn test_an_owner_that_stops_fails_its_offers() {
        let proc = Proc::isolated();
        let observer = proc.client("observer");
        let connector = proc.client("connector");
        let (accepted, mut accepted_rx) = observer.open_port::<Accepted<String>>();
        let (address, mut address_rx) = observer.open_port::<RendezvousAddr>();
        let owner = proc.spawn(Owner {
            accepted: accepted.bind(),
            address,
            acceptor: None,
        });
        let address = tokio::time::timeout(WAIT, address_rx.recv())
            .await
            .unwrap()
            .unwrap();

        owner.stop("test").unwrap();
        tokio::time::timeout(WAIT, owner).await.unwrap();
        match tokio::time::timeout(WAIT, accepted_rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Accepted::Failed { reason } => assert_eq!(reason, "rendezvous stopped"),
            other => panic!("expected a failed offer, got {other:?}"),
        }

        // RDV-11: it gives up at its deadline, not the deadline plus the margin.
        let config = global::lock();
        let _margin = config.override_key(RENDEZVOUS_REPLY_MARGIN, WAIT);
        let started = Instant::now();
        let deadline = started + Duration::from_millis(500);
        let result =
            connect::<TestProtocol>(&connector, &address, "peer".to_string(), deadline).await;
        assert!(matches!(result, Err(ConnectError::TimedOut)));
        assert!(started.elapsed() < WAIT);
    }

    /// Upholds RDV-7.
    ///
    /// A request waiting for an offer is rejected when the rendezvous stops,
    /// instead of waiting out its deadline.
    #[tokio::test]
    async fn test_stopping_rejects_queued_requests() {
        let f = Fixture::new();
        let raw = f.proc.client("raw");
        let queued = f.post(&raw, 1, protocol(), WAIT);
        // Requests from one sender arrive in order, so this rejection
        // proves the first request is already queued.
        let mismatch = f.post(&raw, 2, "some::other::Protocol", WAIT);
        assert_rejected(recv(mismatch).await, "protocol mismatch");

        f.acceptor.offers.handle.stop("test").unwrap();
        assert_rejected(recv(queued).await, "rendezvous stopped");
    }

    /// Hosts a rendezvous in its own state, as an actor that is its own
    /// rendezvous does, and closes it on [`Close`]. [`Hold`] keeps it busy
    /// until notified, so a test can queue messages behind it.
    struct Hosting {
        offers: Option<tokio::sync::oneshot::Sender<Offers<TestProtocol, Hosting>>>,
        rendezvous: Option<RendezvousState<TestProtocol>>,
    }

    /// Close the hosted rendezvous with the reason "closing".
    #[derive(Debug)]
    struct Close;

    /// Handle nothing else until notified.
    #[derive(Debug)]
    struct Hold(Arc<tokio::sync::Notify>);

    /// Send back the number of connectors the hosted state has records for.
    #[derive(Debug)]
    struct CountConnectors(tokio::sync::oneshot::Sender<usize>);

    impl Hosting {
        fn rendezvous(&mut self) -> &mut RendezvousState<TestProtocol> {
            self.rendezvous.as_mut().expect("opened in init")
        }
    }

    #[async_trait]
    impl Actor for Hosting {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let (rendezvous, offers) = RendezvousState::open(this.handle(), 8);
            self.rendezvous = Some(rendezvous);
            let _ = self.offers.take().expect("init runs once").send(offers);
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<RendezvousRequest> for Hosting {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            request: RendezvousRequest,
        ) -> anyhow::Result<()> {
            self.rendezvous().handle_request(cx, request);
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Offer<TestProtocol>> for Hosting {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            offer: Offer<TestProtocol>,
        ) -> anyhow::Result<()> {
            self.rendezvous().handle_offer(cx, offer)?;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Expire> for Hosting {
        async fn handle(&mut self, cx: &Context<Self>, expire: Expire) -> anyhow::Result<()> {
            self.rendezvous().handle_expire(cx, expire);
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<Close> for Hosting {
        async fn handle(&mut self, cx: &Context<Self>, _close: Close) -> anyhow::Result<()> {
            self.rendezvous().close(cx, "closing")
        }
    }

    #[async_trait]
    impl Handler<Hold> for Hosting {
        async fn handle(&mut self, _cx: &Context<Self>, Hold(release): Hold) -> anyhow::Result<()> {
            release.notified().await;
            Ok(())
        }
    }

    #[async_trait]
    impl Handler<CountConnectors> for Hosting {
        async fn handle(
            &mut self,
            _cx: &Context<Self>,
            CountConnectors(count): CountConnectors,
        ) -> anyhow::Result<()> {
            let _ = count.send(self.rendezvous().connectors.len());
            Ok(())
        }
    }

    /// Spawn a [`Hosting`] actor, returning it, its offer handle and its
    /// address.
    async fn hosting(
        proc: &Proc,
    ) -> (
        ActorHandle<Hosting>,
        Offers<TestProtocol, Hosting>,
        RendezvousAddr,
    ) {
        let (offers, offers_rx) = tokio::sync::oneshot::channel();
        let host = proc.spawn(Hosting {
            offers: Some(offers),
            rendezvous: None,
        });
        let address =
            RendezvousAddr::try_from(host.bind::<RendezvousLike>().actor_addr().clone()).unwrap();
        let offers = tokio::time::timeout(WAIT, offers_rx)
            .await
            .unwrap()
            .unwrap();
        (host, offers, address)
    }

    /// The number of connectors `host`'s state has records for, once `host`
    /// has handled every message `cx` handed it before.
    async fn connector_count(host: &ActorHandle<Hosting>, cx: &Client) -> usize {
        let (count, count_rx) = tokio::sync::oneshot::channel();
        host.try_post(cx, CountConnectors(count)).unwrap();
        tokio::time::timeout(WAIT, count_rx).await.unwrap().unwrap()
    }

    async fn next_accepted(accepted_rx: &mut PortReceiver<Accepted<String>>) -> Accepted<String> {
        tokio::time::timeout(WAIT, accepted_rx.recv())
            .await
            .unwrap()
            .unwrap()
    }

    fn closing() -> Accepted<String> {
        Accepted::Failed {
            reason: "closing".to_string(),
        }
    }

    /// Upholds RDV-7 for a hosted rendezvous.
    ///
    /// Closing fails the offer queued in the state.
    #[tokio::test]
    async fn test_closing_a_hosted_rendezvous_fails_its_queued_offer() {
        let proc = Proc::isolated();
        let observer = proc.client("observer");
        let connector = proc.client("connector");
        let (host, offers, address) = hosting(&proc).await;
        let (accepted, mut accepted_rx) = observer.open_port::<Accepted<String>>();

        offers
            .accept(&observer, "offer".to_string(), accepted.bind())
            .unwrap();
        // RDV-2: only a queued offer can fail the check, so this rejection
        // proves the offer is queued, and leaves it there.
        assert!(matches!(
            connect::<TestProtocol>(
                &connector,
                &address,
                "wrong".to_string(),
                deadline(),
            )
            .await,
            Err(ConnectError::Rejected { reason }) if reason == "wrong request"
        ));

        host.try_post(&observer, Close).unwrap();
        assert_eq!(next_accepted(&mut accepted_rx).await, closing());
    }

    /// Upholds RDV-7 and RDV-10 for a hosted rendezvous.
    ///
    /// An offer posted while the rendezvous was open, but handled after it
    /// closed, fails. Once the close is handled, `accept` posts nothing.
    #[tokio::test]
    async fn test_an_offer_handled_after_a_hosted_close_fails() {
        let proc = Proc::isolated();
        let observer = proc.client("observer");
        let (host, offers, _address) = hosting(&proc).await;
        let (accepted, mut accepted_rx) = observer.open_port::<Accepted<String>>();

        // The host handles messages in the order they were posted, so while
        // it holds, the close and then the offer wait behind the hold, and
        // `accept` still finds the rendezvous open.
        let release = Arc::new(tokio::sync::Notify::new());
        host.try_post(&observer, Hold(Arc::clone(&release)))
            .unwrap();
        host.try_post(&observer, Close).unwrap();
        offers
            .accept(&observer, "offer".to_string(), accepted.bind())
            .unwrap();
        release.notify_one();
        assert_eq!(next_accepted(&mut accepted_rx).await, closing());

        assert!(matches!(
            offers.accept(&observer, "late".to_string(), accepted.bind()),
            Err(AcceptError::Delivery(_))
        ));
        assert!(
            tokio::time::timeout(QUIET, accepted_rx.recv())
                .await
                .is_err(),
            "RDV-10: nothing was posted"
        );
    }

    /// Upholds RDV-3 and RDV-4 for a closed rendezvous.
    ///
    /// A closed rendezvous spends no offer, so it keeps no record of a
    /// request it refuses or a cancellation it receives.
    #[tokio::test]
    async fn test_a_closed_hosted_rendezvous_records_no_connector() {
        let proc = Proc::isolated();
        let observer = proc.client("observer");
        let connector = proc.client("connector");
        let (host, _offers, address) = hosting(&proc).await;

        // The host handles messages handed to it in order, so the count
        // follows the close.
        host.try_post(&observer, Close).unwrap();
        assert_eq!(connector_count(&host, &observer).await, 0);

        // A cancellation for a number another connector hasn't sent, then a
        // request, from one sender on one port. They arrive in order, so the
        // refusal proves the cancellation was handled.
        address.rendezvous().port::<RendezvousRequest>().post(
            &connector,
            RendezvousRequest::CancelConnect {
                id: id(&observer, 1),
            },
        );
        assert!(matches!(
            connect::<TestProtocol>(&connector, &address, "peer".to_string(), deadline()).await,
            Err(ConnectError::Rejected { reason }) if reason == "closing"
        ));
        assert_eq!(
            connector_count(&host, &observer).await,
            0,
            "a closed rendezvous records neither the refused request nor the cancellation"
        );
    }

    /// Upholds RDV-10 for a hosted rendezvous whose actor stopped without
    /// closing it.
    ///
    /// The state never closed, so `accept` gets past its own check and
    /// reports the mailbox's refusal.
    #[tokio::test]
    async fn test_accept_reports_a_stopped_host_that_never_closed() {
        let proc = Proc::isolated();
        let observer = proc.client("observer");
        let (host, offers, _address) = hosting(&proc).await;
        let (accepted, _accepted_rx) = observer.open_port::<Accepted<String>>();

        host.stop("test").unwrap();
        tokio::time::timeout(WAIT, host.clone()).await.unwrap();
        assert!(
            *offers.open.lock().unwrap_or_else(PoisonError::into_inner),
            "the state never closed, so only the mailbox can refuse"
        );

        let result = offers.accept(&observer, "offer".to_string(), accepted.bind());
        assert!(
            matches!(result, Err(AcceptError::Delivery(_))),
            "{result:?}"
        );
    }

    /// An offered value whose encoding, once started, waits until the test
    /// releases it. It is never decoded.
    #[derive(Debug, Named)]
    struct HeldValue {
        started: std::sync::mpsc::SyncSender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Serialize for HeldValue {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let _ = self.started.send(());
            let _ = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv();
            serializer.serialize_unit()
        }
    }

    impl<'de> Deserialize<'de> for HeldValue {
        fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
            Err(serde::de::Error::custom("a held value is never decoded"))
        }
    }

    #[derive(Named)]
    struct HeldProtocol;

    impl RendezvousProtocol for HeldProtocol {
        type Provides = HeldValue;
        type InExchangeFor = String;
    }

    /// The actor the offer handle posts to; no offer reaches it in these
    /// tests.
    #[derive(Debug)]
    struct OfferSink;

    impl Actor for OfferSink {}

    #[async_trait]
    impl Handler<Offer<HeldProtocol>> for OfferSink {
        async fn handle(
            &mut self,
            _cx: &Context<Self>,
            _offer: Offer<HeldProtocol>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// Upholds RDV-10 without delaying `close`.
    ///
    /// `accept` doesn't hold the lock `close` needs while it encodes an
    /// offer, so `close` finishes while an encoding is held, and `accept` then
    /// posts nothing.
    #[tokio::test]
    async fn test_close_does_not_wait_for_an_offer_being_encoded() {
        let proc = Proc::isolated();
        let owner = proc.client("owner");
        let closer = proc.client("closer");
        let (mut rendezvous, offers) =
            RendezvousState::<HeldProtocol>::open(proc.spawn(OfferSink), 1);
        let (result, _result_rx) = owner.open_port::<Accepted<String>>();
        let result = result.bind();
        let (started, started_rx) = std::sync::mpsc::sync_channel(1);
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        let held = HeldValue {
            started,
            release: Mutex::new(release_rx),
        };

        let accepting = std::thread::spawn(move || offers.accept(&owner, held, result));
        tokio::task::spawn_blocking(move || started_rx.recv_timeout(WAIT))
            .await
            .unwrap()
            .expect("accept started encoding the offer");

        let (closed, closed_rx) = std::sync::mpsc::sync_channel(1);
        let closing = std::thread::spawn(move || {
            let _ = closed.send(rendezvous.close(&closer, "closing").is_ok());
        });
        let closed = tokio::task::spawn_blocking(move || closed_rx.recv_timeout(WAIT))
            .await
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(
            closed,
            Ok(true),
            "close finished while the encoding was held"
        );

        let accepted = accepting.join().unwrap();
        assert!(
            matches!(accepted, Err(AcceptError::Delivery(_))),
            "an offer encoded across the close isn't posted: {accepted:?}"
        );
        closing.join().unwrap();
    }

    /// Upholds RDV-10 for a rendezvous state that closed before `accept`.
    ///
    /// `accept` refuses before it encodes, so the offered value's serializer
    /// never runs.
    #[tokio::test]
    async fn test_accept_after_close_encodes_nothing() {
        let proc = Proc::isolated();
        let owner = proc.client("owner");
        let (mut rendezvous, offers) =
            RendezvousState::<HeldProtocol>::open(proc.spawn(OfferSink), 1);
        rendezvous.close(&owner, "closing").unwrap();
        let (result, _result_rx) = owner.open_port::<Accepted<String>>();
        let (started, started_rx) = std::sync::mpsc::sync_channel(1);
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        // Released in advance, so an encoding that did start couldn't block.
        release.send(()).unwrap();
        let held = HeldValue {
            started,
            release: Mutex::new(release_rx),
        };

        let accepted = offers.accept(&owner, held, result.bind());
        assert!(
            matches!(accepted, Err(AcceptError::Delivery(_))),
            "{accepted:?}"
        );
        assert!(
            started_rx.try_recv().is_err(),
            "accept encoded an offer it refused"
        );
    }

    /// Upholds RDV-8.
    ///
    /// A reply to a connector that stopped listening doesn't fault the
    /// rendezvous.
    #[tokio::test]
    async fn test_a_departed_connector_does_not_fault_the_rendezvous() {
        let mut f = Fixture::new();
        let raw = f.proc.client("raw");
        let connector = f.proc.client("connector");
        drop(f.post(&raw, 1, protocol(), Duration::from_millis(100)));
        tokio::time::sleep(QUIET).await;

        f.accept("offer");
        assert_eq!(f.connect(&connector, "peer").await.unwrap(), "offer");
        assert_eq!(f.next_accepted().await, paired("peer"));
    }

    /// A caller-written rendezvous holding one offer: it refuses the first
    /// request and pairs the second.
    #[derive(Debug, Default)]
    struct Picky {
        refused: bool,
    }

    impl Actor for Picky {}

    #[async_trait]
    impl Handler<RendezvousRequest> for Picky {
        async fn handle(
            &mut self,
            cx: &Context<Self>,
            request: RendezvousRequest,
        ) -> anyhow::Result<()> {
            let RendezvousRequest::Connect(connect) = request else {
                return Ok(());
            };
            let answer = if self.refused {
                ConnectReply::Paired {
                    value: wirevalue::Any::serialize(&"custom".to_string())?,
                }
            } else {
                self.refused = true;
                ConnectReply::Rejected {
                    reason: "not yet".to_string(),
                }
            };
            connect.reply.post(cx, answer);
            Ok(())
        }
    }

    /// Exercises the reply part of the module's custom rendezvous contract.
    /// A caller-written actor answers `connect` by address, first with a
    /// rejection and then with an offered value.
    #[tokio::test]
    async fn test_a_caller_written_rendezvous_answers_connect() {
        let proc = Proc::isolated();
        let connector = proc.client("connector");
        let picky = proc.spawn(Picky::default());
        let address =
            RendezvousAddr::try_from(picky.bind::<RendezvousLike>().actor_addr().clone()).unwrap();

        let first =
            connect::<TestProtocol>(&connector, &address, "peer".to_string(), deadline()).await;
        assert!(matches!(first, Err(ConnectError::Rejected { reason }) if reason == "not yet"));
        let second =
            connect::<TestProtocol>(&connector, &address, "peer".to_string(), deadline()).await;
        assert_eq!(second.unwrap(), "custom");
    }

    fn actor_at(location: &str) -> ActorAddr {
        let proc = Proc::isolated();
        let id = proc.client("probe").self_addr().id().clone();
        ActorAddr::new(id, location.parse().unwrap())
    }

    /// Upholds RDV-9.
    ///
    /// Every accepted form round-trips through its printed form,
    /// including the examples' transports.
    #[tokio::test]
    async fn test_addresses_round_trip() {
        let mut locations = vec![
            "tcp://127.0.0.1:2345",
            "tcp://[::1]:2345",
            "metatls://devhost.example.com:2345",
            "quic://devhost.example.com:2345",
            "inproc://7",
            "ipc:///tmp/rendezvous.sock",
            "tls://devhost.example.com:2345",
            "metaquic://devhost.example.com:2345",
            "vsock://3:2345",
            "vsock:///tmp/vmm.sock:2345",
            "gateway.tcp://127.0.0.1:2345",
            "gateway.metatls://devhost.example.com:2345",
        ];
        // Elsewhere an abstract name maps to a generated filesystem path,
        // which prints as that path.
        if cfg!(target_os = "linux") {
            locations.extend(["ipc://@rendezvous", "ipc://@@@rendezvous"]);
        }
        for location in locations {
            let address = RendezvousAddr::try_from(actor_at(location)).unwrap();
            let text = address.to_string();
            let parsed: RendezvousAddr = text.parse().unwrap();
            assert_eq!(parsed, address, "{location} round-trips");
            assert!(text.ends_with(location));
        }
    }

    /// Upholds RDV-9.
    ///
    /// Bind-only, listener-adopting, unsupported and suffixed forms are
    /// refused, and so is a location whose text contains `?`.
    #[tokio::test]
    async fn test_unusable_addresses_are_refused() {
        let good = RendezvousAddr::try_from(actor_at("tcp://127.0.0.1:2345")).unwrap();
        let id = good.actor_addr().id();
        let with = |location: &str| format!("{id}@{location}");

        assert!(matches!(
            format!("{good}?join=parent").parse::<RendezvousAddr>(),
            Err(AddressError::JoinUnsupported)
        ));
        assert!(matches!(
            format!("{good}?other").parse::<RendezvousAddr>(),
            Err(AddressError::Malformed { .. })
        ));
        assert!(matches!(
            RendezvousAddr::try_from(actor_at("ipc:///tmp/worker?1.sock")),
            Err(AddressError::Malformed { reason, .. }) if reason == "unknown suffix after '?'"
        ));
        for location in [
            "tcp://*:2345",
            "tcp://0.0.0.0:2345",
            "tcp://[::]:2345",
            "tcp://127.0.0.1:0",
            // Parsing this would adopt descriptor 5 as a listener.
            "tcp://127.0.0.1:fd5",
            "tcp://127.0.0.1:2345@tcp://0.0.0.0:2345",
            "metatls://*:2345",
            "metatls://[::]:2345",
            "metatls://0.0.0.0:2345",
            "metatls://devhost.example.com:0",
            "quic://*:2345",
            "quic://[::]:2345",
            "quic://0.0.0.0:2345",
            "quic://devhost.example.com:0",
            "quic://devhost.example.com:fd",
            "tls://0.0.0.0:2345",
            "tls://*:2345",
            "tls://devhost.example.com:0",
            "metaquic://[::]:2345",
            "vsock://4294967295:2345",
            "vsock://3:4294967295",
            "vsock:///tmp/vmm.sock:4294967295",
        ] {
            assert!(
                matches!(
                    with(location).parse::<RendezvousAddr>(),
                    Err(AddressError::BindOnly { .. })
                ),
                "{location} is bind-only"
            );
        }
        assert!(matches!(
            with("unknown://devhost.example.com:2345").parse::<RendezvousAddr>(),
            Err(AddressError::Unsupported { .. })
        ));
        for address in [
            "no-location".to_string(),
            with(""),
            with("tcp://127.0.0.1"),
            with("tcp://127.0.0.1:port"),
            with("quic://:2345"),
            "not an id@tcp://127.0.0.1:2345".to_string(),
        ] {
            assert!(
                matches!(
                    address.parse::<RendezvousAddr>(),
                    Err(AddressError::Malformed { .. })
                ),
                "{address} is malformed"
            );
        }
    }

    /// Upholds RDV-9.
    ///
    /// `open` refuses a proc whose location can't be dialed.
    #[tokio::test]
    async fn test_open_refuses_a_bind_only_location() {
        let proc = Proc::isolated();
        let owner = proc.client("owner");
        proc.set_default_location("tcp://[::]:0".parse().unwrap());
        assert!(matches!(
            open::<TestProtocol>(&owner),
            Err(AddressError::BindOnly { .. })
        ));
    }
}
