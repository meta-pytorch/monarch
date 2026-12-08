/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Typed capability references for Hyperactor actors and ports.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::marker::PhantomData;

use derivative::Derivative;
use hyperactor_config::Flattrs;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use typeuri::Named;

use crate::Actor;
use crate::ActorAddr;
use crate::ActorHandle;
use crate::Endpoint;
use crate::EndpointLocation;
use crate::PortAddr;
use crate::RemoteEndpoint;
use crate::RemoteHandles;
use crate::RemoteMessage;
use crate::accum::IdleFlushReducerOpts;
use crate::accum::ReducerMode;
use crate::accum::ReducerSpec;
use crate::accum::StreamingReducerOpts;
use crate::actor::Binds;
use crate::actor::Referable;
use crate::context;
use crate::context::MailboxExt;
use crate::mailbox::DeliveryFailureReport;
use crate::mailbox::MailboxSenderError;
use crate::mailbox::MailboxSenderErrorKind;
use crate::mailbox::PortSink;
use crate::port::Port;

/// ActorRefs are typed references to actors.
#[derive(typeuri::Named)]
pub struct ActorRef<A: Referable> {
    pub(crate) actor_addr: ActorAddr,
    // fn() -> A so that the struct remains Send
    phantom: PhantomData<fn() -> A>,
}

impl<A: Referable> ActorRef<A> {
    /// Get the remote port for message type [`M`] for the referenced actor.
    pub fn port<M: RemoteMessage>(&self) -> PortRef<M>
    where
        A: RemoteHandles<M>,
    {
        PortRef::attest(self.actor_addr.port_addr(Port::handler::<M>()))
    }

    /// The caller guarantees that the provided actor ID is also a valid,
    /// typed reference.  This is usually invoked to provide a guarantee
    /// that an externally-provided actor ID (e.g., through a command
    /// line argument) is a valid reference.
    pub fn attest(actor_addr: ActorAddr) -> Self {
        Self {
            actor_addr,
            phantom: PhantomData,
        }
    }

    /// The actor address corresponding with this reference.
    pub fn actor_addr(&self) -> &ActorAddr {
        &self.actor_addr
    }

    /// Convert this actor reference into its corresponding actor address.
    pub fn into_actor_addr(self) -> ActorAddr {
        self.actor_addr
    }

    /// Attempt to downcast this reference into a (local) actor handle.
    /// This will only succeed when the referenced actor is in the same
    /// proc as the caller.
    pub fn downcast_handle(&self, cx: &impl context::Actor) -> Option<ActorHandle<A>>
    where
        A: Actor,
    {
        cx.instance().proc().resolve_actor_ref(self)
    }
}

impl<A, B> From<&ActorRef<A>> for ActorRef<B>
where
    A: Actor + Referable,
    B: Binds<A>,
{
    fn from(value: &ActorRef<A>) -> Self {
        ActorRef::attest(value.actor_addr().clone())
    }
}

impl<A, M> Endpoint<M> for &ActorRef<A>
where
    A: Referable + RemoteHandles<M>,
    M: RemoteMessage,
{
    fn endpoint_location(&self) -> EndpointLocation {
        EndpointLocation::Actor(self.actor_addr.clone())
    }

    fn post<C>(self, cx: &C, message: M)
    where
        C: context::Actor,
    {
        RemoteEndpoint::post_with_headers(self, cx, Flattrs::new(), message)
    }
}

impl<A, M> RemoteEndpoint<M> for &ActorRef<A>
where
    A: Referable + RemoteHandles<M>,
    M: RemoteMessage,
{
    fn post_with_headers<C>(self, cx: &C, headers: Flattrs, message: M)
    where
        C: context::Actor,
    {
        RemoteEndpoint::post_with_headers(&self.port(), cx, headers, message)
    }
}

// Implement Serialize manually, without requiring A: Serialize
impl<A: Referable> Serialize for ActorRef<A> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Serialize only the fields that don't depend on A
        self.actor_addr.serialize(serializer)
    }
}

// Implement Deserialize manually, without requiring A: Deserialize
impl<'de, A: Referable> Deserialize<'de> for ActorRef<A> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let actor_addr = <ActorAddr>::deserialize(deserializer)?;
        Ok(ActorRef {
            actor_addr,
            phantom: PhantomData,
        })
    }
}

// Implement Debug manually, without requiring A: Debug
impl<A: Referable> fmt::Debug for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorRef")
            .field("actor_addr", &self.actor_addr)
            .field("type", &std::any::type_name::<A>())
            .finish()
    }
}

impl<A: Referable> fmt::Display for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.actor_addr, f)?;
        write!(f, "<{}>", std::any::type_name::<A>())
    }
}

// We implement Clone manually to avoid imposing A: Clone.
impl<A: Referable> Clone for ActorRef<A> {
    fn clone(&self) -> Self {
        Self {
            actor_addr: self.actor_addr.clone(),
            phantom: PhantomData,
        }
    }
}

impl<A: Referable> PartialEq for ActorRef<A> {
    fn eq(&self, other: &Self) -> bool {
        self.actor_addr == other.actor_addr
    }
}

impl<A: Referable> Eq for ActorRef<A> {}

impl<A: Referable> PartialOrd for ActorRef<A> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<A: Referable> Ord for ActorRef<A> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.actor_addr.cmp(&other.actor_addr)
    }
}

impl<A: Referable> Hash for ActorRef<A> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.actor_addr.hash(state);
    }
}

/// A reference to a remote port. All messages passed through
/// PortRefs will be serialized. PortRefs are always streaming.
#[derive(Debug, Derivative, typeuri::Named)]
#[derivative(PartialEq, Eq, PartialOrd, Hash, Ord)]
pub struct PortRef<M> {
    port_addr: PortAddr,
    #[derivative(
        PartialEq = "ignore",
        PartialOrd = "ignore",
        Ord = "ignore",
        Hash = "ignore"
    )]
    reducer_spec: Option<ReducerSpec>,
    #[derivative(
        PartialEq = "ignore",
        PartialOrd = "ignore",
        Ord = "ignore",
        Hash = "ignore"
    )]
    streaming_opts: StreamingReducerOpts,
    phantom: PhantomData<M>,
    return_undeliverable: bool,
    #[derivative(
        PartialEq = "ignore",
        PartialOrd = "ignore",
        Ord = "ignore",
        Hash = "ignore"
    )]
    unsplit: bool,
}

#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
pub struct PortRefRepr {
    port_addr: PortAddr,
    reducer_spec: Option<ReducerSpec>,
    streaming_opts: StreamingReducerOpts,
    return_undeliverable: bool,
    unsplit: bool,
}

impl PortRefRepr {
    /// This port's address.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// The typehash of this port's reducer, if any.
    pub fn reducer_spec(&self) -> &Option<ReducerSpec> {
        &self.reducer_spec
    }

    /// This port's streaming reducer options.
    pub fn streaming_opts(&self) -> &StreamingReducerOpts {
        &self.streaming_opts
    }

    /// Get whether undeliverable messages should be returned to the sender.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Whether the port must not be split.
    pub fn unsplit(&self) -> bool {
        self.unsplit
    }

    /// Update this port's address.
    pub fn update_port_addr(&mut self, port_addr: PortAddr) {
        self.port_addr = port_addr;
    }
}

impl<M> TryFrom<&PortRef<M>> for PortRefRepr {
    type Error = serde_multipart::Error;

    fn try_from(port_ref: &PortRef<M>) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: port_ref.port_addr.clone(),
            reducer_spec: port_ref.reducer_spec.clone(),
            streaming_opts: port_ref.streaming_opts.clone(),
            return_undeliverable: port_ref.return_undeliverable,
            unsplit: port_ref.unsplit,
        })
    }
}

impl<M> TryFrom<PortRefRepr> for PortRef<M> {
    type Error = serde_multipart::Error;

    fn try_from(repr: PortRefRepr) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: repr.port_addr,
            reducer_spec: repr.reducer_spec,
            streaming_opts: repr.streaming_opts,
            phantom: PhantomData,
            return_undeliverable: repr.return_undeliverable,
            unsplit: repr.unsplit,
        })
    }
}

serde_multipart::part_codec! {
    impl<M> PortRef<M>
    {
        type Repr = PortRefRepr;
    }
}

impl<M: RemoteMessage> PortRef<M> {
    /// The caller attests that the provided port address identifies a
    /// reachable typed port for message type `M`.
    pub fn attest(port_addr: PortAddr) -> Self {
        Self {
            port_addr,
            reducer_spec: None,
            streaming_opts: StreamingReducerOpts::default(),
            phantom: PhantomData,
            return_undeliverable: true,
            unsplit: false,
        }
    }

    /// The caller attests that the provided port address identifies a
    /// reachable typed port for message type `M`.
    pub fn attest_reducible(
        port_addr: PortAddr,
        reducer_spec: Option<ReducerSpec>,
        streaming_opts: StreamingReducerOpts,
    ) -> Self {
        Self {
            port_addr,
            reducer_spec,
            streaming_opts,
            phantom: PhantomData,
            return_undeliverable: true,
            unsplit: false,
        }
    }

    /// Prevents the port from being split.
    pub fn unsplit(mut self) -> Self {
        self.unsplit = true;
        self
    }

    /// The caller attests that the provided actor exposes a reachable handler
    /// port for message type `M`.
    pub fn attest_handler_port(actor: &ActorAddr) -> Self {
        PortRef::<M>::attest(actor.port_addr(Port::handler::<M>()))
    }

    /// The typehash of this port's reducer, if any. Reducers
    /// may be used to coalesce messages sent to a port.
    pub fn reducer_spec(&self) -> &Option<ReducerSpec> {
        &self.reducer_spec
    }

    /// This port's address.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// Convert this PortRef into its corresponding port address.
    pub fn into_port_addr(self) -> PortAddr {
        self.port_addr
    }

    /// Convert this streaming reference into an idle-flush reference to the same port.
    ///
    /// For example, a reference to port `7` remains addressed to port `7`, while
    /// `reducer_opts` tells each cast split when to flush its reduced replies.
    pub fn into_idle_flush(self, reducer_opts: IdleFlushReducerOpts) -> IdleFlushPortRef<M> {
        IdleFlushPortRef {
            port_addr: self.port_addr,
            reducer_spec: self.reducer_spec,
            streaming_opts: self.streaming_opts,
            reducer_opts,
            return_undeliverable: self.return_undeliverable,
            unsplit: self.unsplit,
            phantom: PhantomData,
        }
    }

    /// coerce it into OncePortRef so we can send messages to this port from
    /// APIs requires OncePortRef.
    pub fn into_once(self) -> OncePortRef<M> {
        let return_undeliverable = self.return_undeliverable;
        let unsplit = self.unsplit;
        let mut once = OncePortRef::attest(self.into_port_addr());
        once.return_undeliverable = return_undeliverable;
        once.unsplit = unsplit;
        once
    }

    /// Post a serialized message to this port, provided a sending capability, such as
    /// [`crate::actor::Instance`].
    pub fn post_serialized(
        &self,
        cx: &impl context::Actor,
        mut headers: Flattrs,
        message: wirevalue::Any,
    ) {
        crate::mailbox::headers::set_send_timestamp(&mut headers);
        crate::mailbox::headers::set_rust_message_type::<M>(&mut headers);
        cx.post(
            self.port_addr.clone(),
            headers,
            message,
            self.return_undeliverable,
            context::SeqInfoPolicy::AssignNew,
        );
    }

    /// Convert this port into a sink that can be used to send messages using the given capability.
    pub fn into_sink<C: context::Actor>(self, cx: C) -> PortSink<C, M> {
        PortSink::new(cx, self)
    }

    /// Get whether or not messages sent to this port that are undeliverable should
    /// be returned to the sender.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Set whether or not messages sent to this port that are undeliverable
    /// should be returned to the sender.
    pub fn return_undeliverable(&mut self, return_undeliverable: bool) {
        self.return_undeliverable = return_undeliverable;
    }
}

impl<M> Endpoint<M> for &PortRef<M>
where
    M: RemoteMessage,
{
    fn endpoint_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr.clone())
    }

    fn post<C>(self, cx: &C, message: M)
    where
        C: context::Actor,
    {
        RemoteEndpoint::post_with_headers(self, cx, Flattrs::new(), message)
    }
}

impl<M> RemoteEndpoint<M> for &PortRef<M>
where
    M: RemoteMessage,
{
    fn post_with_headers<C>(self, cx: &C, headers: Flattrs, message: M)
    where
        C: context::Actor,
    {
        let serialized = match wirevalue::Any::serialize(&message).map_err(|err| {
            MailboxSenderError::new_bound(
                self.port_addr.clone(),
                MailboxSenderErrorKind::Serialize(err.into()),
            )
        }) {
            Ok(serialized) => serialized,
            Err(err) => {
                cx.instance()
                    .report_delivery_failure(DeliveryFailureReport::from_send_error::<M>(
                        cx.mailbox().actor_addr().clone(),
                        self.endpoint_location(),
                        &err,
                    ));
                return;
            }
        };
        self.post_serialized(cx, headers, serialized);
    }
}

impl<M: RemoteMessage> Clone for PortRef<M> {
    fn clone(&self) -> Self {
        Self {
            port_addr: self.port_addr.clone(),
            reducer_spec: self.reducer_spec.clone(),
            streaming_opts: self.streaming_opts.clone(),
            phantom: PhantomData,
            return_undeliverable: self.return_undeliverable,
            unsplit: self.unsplit,
        }
    }
}

impl<M: RemoteMessage> fmt::Display for PortRef<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.port_addr, f)
    }
}

/// A reusable remote port reference whose cast-tree proxies flush reduced updates after idling.
#[derive(Debug, PartialEq, typeuri::Named)]
pub struct IdleFlushPortRef<M> {
    port_addr: PortAddr,
    reducer_spec: Option<ReducerSpec>,
    streaming_opts: StreamingReducerOpts,
    reducer_opts: IdleFlushReducerOpts,
    return_undeliverable: bool,
    unsplit: bool,
    phantom: PhantomData<M>,
}

#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
pub struct IdleFlushPortRefRepr {
    port_addr: PortAddr,
    reducer_spec: Option<ReducerSpec>,
    streaming_opts: StreamingReducerOpts,
    reducer_opts: IdleFlushReducerOpts,
    return_undeliverable: bool,
    unsplit: bool,
}

impl IdleFlushPortRefRepr {
    /// Return the destination address; for a reference to port `7`, this returns port `7`.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// Return the reducer specification; a non-reducible port returns `None`.
    pub fn reducer_spec(&self) -> Option<&ReducerSpec> {
        self.reducer_spec.as_ref()
    }

    /// Return the idle-flush reducer options.
    pub fn reducer_opts(&self) -> &IdleFlushReducerOpts {
        &self.reducer_opts
    }

    /// Return the undeliverable policy; a port configured to drop failures returns `false`.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Return whether splitting is disabled; an unsplit reference returns `true`.
    pub fn unsplit(&self) -> bool {
        self.unsplit
    }

    /// Replace the destination address; changing port `7` to port `8` makes later sends use `8`.
    pub fn update_port_addr(&mut self, port_addr: PortAddr) {
        self.port_addr = port_addr;
    }
}

impl<M> TryFrom<&IdleFlushPortRef<M>> for IdleFlushPortRefRepr {
    type Error = serde_multipart::Error;

    fn try_from(port_ref: &IdleFlushPortRef<M>) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: port_ref.port_addr.clone(),
            reducer_spec: port_ref.reducer_spec.clone(),
            streaming_opts: port_ref.streaming_opts.clone(),
            reducer_opts: port_ref.reducer_opts.clone(),
            return_undeliverable: port_ref.return_undeliverable,
            unsplit: port_ref.unsplit,
        })
    }
}

impl<M> TryFrom<IdleFlushPortRefRepr> for IdleFlushPortRef<M> {
    type Error = serde_multipart::Error;

    fn try_from(repr: IdleFlushPortRefRepr) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: repr.port_addr,
            reducer_spec: repr.reducer_spec,
            streaming_opts: repr.streaming_opts,
            reducer_opts: repr.reducer_opts,
            return_undeliverable: repr.return_undeliverable,
            unsplit: repr.unsplit,
            phantom: PhantomData,
        })
    }
}

serde_multipart::part_codec! {
    impl<M> IdleFlushPortRef<M>
    {
        type Repr = IdleFlushPortRefRepr;
    }
}

impl<M: RemoteMessage> IdleFlushPortRef<M> {
    /// The typehash of this port's reducer, if any.
    pub fn reducer_spec(&self) -> &Option<ReducerSpec> {
        &self.reducer_spec
    }

    /// This port's address.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// Convert this IdleFlushPortRef into its corresponding port address.
    pub fn into_port_addr(self) -> PortAddr {
        self.port_addr
    }

    /// Post a serialized message to this port, provided a sending capability, such as
    /// [`crate::actor::Instance`].
    pub fn post_serialized(
        &self,
        cx: &impl context::Actor,
        mut headers: Flattrs,
        message: wirevalue::Any,
    ) {
        crate::mailbox::headers::set_send_timestamp(&mut headers);
        crate::mailbox::headers::set_rust_message_type::<M>(&mut headers);
        cx.post(
            self.port_addr.clone(),
            headers,
            message,
            self.return_undeliverable,
            context::SeqInfoPolicy::AssignNew,
        );
    }

    /// Get whether or not messages sent to this port that are undeliverable should
    /// be returned to the sender.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Set whether or not messages sent to this port that are undeliverable
    /// should be returned to the sender.
    pub fn return_undeliverable(&mut self, return_undeliverable: bool) {
        self.return_undeliverable = return_undeliverable;
    }
}

impl<M> Endpoint<M> for &IdleFlushPortRef<M>
where
    M: RemoteMessage,
{
    fn endpoint_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr.clone())
    }

    fn post<C>(self, cx: &C, message: M)
    where
        C: context::Actor,
    {
        RemoteEndpoint::post_with_headers(self, cx, Flattrs::new(), message)
    }
}

impl<M> RemoteEndpoint<M> for &IdleFlushPortRef<M>
where
    M: RemoteMessage,
{
    fn post_with_headers<C>(self, cx: &C, headers: Flattrs, message: M)
    where
        C: context::Actor,
    {
        let serialized = match wirevalue::Any::serialize(&message).map_err(|err| {
            MailboxSenderError::new_bound(
                self.port_addr.clone(),
                MailboxSenderErrorKind::Serialize(err.into()),
            )
        }) {
            Ok(serialized) => serialized,
            Err(err) => {
                cx.instance()
                    .report_delivery_failure(DeliveryFailureReport::from_send_error::<M>(
                        cx.mailbox().actor_addr().clone(),
                        self.endpoint_location(),
                        &err,
                    ));
                return;
            }
        };
        self.post_serialized(cx, headers, serialized);
    }
}

impl<M: RemoteMessage> Clone for IdleFlushPortRef<M> {
    fn clone(&self) -> Self {
        Self {
            port_addr: self.port_addr.clone(),
            reducer_spec: self.reducer_spec.clone(),
            streaming_opts: self.streaming_opts.clone(),
            reducer_opts: self.reducer_opts.clone(),
            return_undeliverable: self.return_undeliverable,
            unsplit: self.unsplit,
            phantom: PhantomData,
        }
    }
}

/// A remote reference to a [`OncePort`]. References are serializable
/// and may be passed to remote actors, which can then use it to send
/// a message to this port.
#[derive(Debug, PartialEq)]
pub struct OncePortRef<M> {
    port_addr: PortAddr,
    reducer_spec: Option<ReducerSpec>,
    return_undeliverable: bool,
    unsplit: bool,
    one_reply_per_sender: bool,
    phantom: PhantomData<M>,
}

#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, typeuri::Named)]
pub struct OncePortRefRepr {
    port_addr: PortAddr,
    reducer_spec: Option<ReducerSpec>,
    return_undeliverable: bool,
    unsplit: bool,
    one_reply_per_sender: bool,
}

impl OncePortRefRepr {
    /// This port's address.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// The typehash of this port's reducer, if any.
    pub fn reducer_spec(&self) -> &Option<ReducerSpec> {
        &self.reducer_spec
    }

    /// Get whether undeliverable messages should be returned to the sender.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Whether the port must not be split.
    pub fn unsplit(&self) -> bool {
        self.unsplit
    }

    /// Update this port's address.
    pub fn update_port_addr(&mut self, port_addr: PortAddr) {
        self.port_addr = port_addr;
    }

    /// Split a one-shot reducer at this hop, preserving its reply sequencing policy.
    pub fn split(&self, cx: &impl context::Actor, expected: usize) -> anyhow::Result<PortAddr> {
        cx.split(
            self.port_addr.clone(),
            self.reducer_spec.clone(),
            ReducerMode::Once(expected),
            true,
            context::SeqInfoPolicy::for_reply(self.one_reply_per_sender),
        )
    }
}

impl<M> TryFrom<&OncePortRef<M>> for OncePortRefRepr {
    type Error = serde_multipart::Error;

    fn try_from(port_ref: &OncePortRef<M>) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: port_ref.port_addr.clone(),
            reducer_spec: port_ref.reducer_spec.clone(),
            return_undeliverable: port_ref.return_undeliverable,
            unsplit: port_ref.unsplit,
            one_reply_per_sender: port_ref.one_reply_per_sender,
        })
    }
}

impl<M> TryFrom<OncePortRefRepr> for OncePortRef<M> {
    type Error = serde_multipart::Error;

    fn try_from(repr: OncePortRefRepr) -> serde_multipart::Result<Self> {
        Ok(Self {
            port_addr: repr.port_addr,
            reducer_spec: repr.reducer_spec,
            return_undeliverable: repr.return_undeliverable,
            unsplit: repr.unsplit,
            one_reply_per_sender: repr.one_reply_per_sender,
            phantom: PhantomData,
        })
    }
}

serde_multipart::part_codec! {
    impl<M> OncePortRef<M>
    {
        type Repr = OncePortRefRepr;
    }
}

impl<M: RemoteMessage> OncePortRef<M> {
    pub(crate) fn attest(port_addr: PortAddr) -> Self {
        Self {
            port_addr,
            reducer_spec: None,
            return_undeliverable: true,
            unsplit: false,
            one_reply_per_sender: false,
            phantom: PhantomData,
        }
    }

    /// The caller attests that the provided PortId can be
    /// converted to a reachable, typed once port reference.
    pub fn attest_reducible(port_addr: PortAddr, reducer_spec: Option<ReducerSpec>) -> Self {
        Self {
            port_addr,
            reducer_spec,
            return_undeliverable: true,
            unsplit: false,
            one_reply_per_sender: false,
            phantom: PhantomData,
        }
    }

    /// Prevents the port from being split.
    pub fn unsplit(mut self) -> Self {
        self.unsplit = true;
        self
    }

    /// Omit sender-side sequence tracking for a fresh reply port. Each sender
    /// must contribute at most one reply to this port, including through aliases.
    pub fn with_one_reply_per_sender(mut self) -> Self {
        self.one_reply_per_sender = true;
        self
    }

    /// The typehash of this port's reducer, if any.
    pub fn reducer_spec(&self) -> &Option<ReducerSpec> {
        &self.reducer_spec
    }

    /// This port's address.
    pub fn port_addr(&self) -> &PortAddr {
        &self.port_addr
    }

    /// Convert this OncePortRef into its corresponding port address.
    pub fn into_port_addr(self) -> PortAddr {
        self.port_addr
    }

    /// Get whether or not messages sent to this port that are undeliverable should
    /// be returned to the sender.
    pub fn get_return_undeliverable(&self) -> bool {
        self.return_undeliverable
    }

    /// Set whether or not messages sent to this port that are undeliverable
    /// should be returned to the sender.
    pub fn return_undeliverable(&mut self, return_undeliverable: bool) {
        self.return_undeliverable = return_undeliverable;
    }
}

impl<M> Endpoint<M> for OncePortRef<M>
where
    M: RemoteMessage,
{
    fn endpoint_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr.clone())
    }

    fn post<C>(self, cx: &C, message: M)
    where
        C: context::Actor,
    {
        RemoteEndpoint::post_with_headers(self, cx, Flattrs::new(), message)
    }
}

impl<M> RemoteEndpoint<M> for OncePortRef<M>
where
    M: RemoteMessage,
{
    fn post_with_headers<C>(self, cx: &C, mut headers: Flattrs, message: M)
    where
        C: context::Actor,
    {
        crate::mailbox::headers::set_send_timestamp(&mut headers);
        let serialized = match wirevalue::Any::serialize(&message).map_err(|err| {
            MailboxSenderError::new_bound(
                self.port_addr.clone(),
                MailboxSenderErrorKind::Serialize(err.into()),
            )
        }) {
            Ok(serialized) => serialized,
            Err(err) => {
                cx.instance()
                    .report_delivery_failure(DeliveryFailureReport::from_send_error::<M>(
                        cx.mailbox().actor_addr().clone(),
                        self.endpoint_location(),
                        &err,
                    ));
                return;
            }
        };
        cx.post(
            self.port_addr.clone(),
            headers,
            serialized,
            self.return_undeliverable,
            context::SeqInfoPolicy::for_reply(self.one_reply_per_sender),
        );
    }
}

impl<M: RemoteMessage> Clone for OncePortRef<M> {
    fn clone(&self) -> Self {
        Self {
            port_addr: self.port_addr.clone(),
            reducer_spec: self.reducer_spec.clone(),
            return_undeliverable: self.return_undeliverable,
            unsplit: self.unsplit,
            one_reply_per_sender: self.one_reply_per_sender,
            phantom: PhantomData,
        }
    }
}

impl<M: RemoteMessage> fmt::Display for OncePortRef<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.port_addr, f)
    }
}

impl<M: RemoteMessage> Named for OncePortRef<M> {
    fn typename() -> &'static str {
        wirevalue::intern_typename!(Self, "hyperactor::mailbox::OncePortRef<{}>", M)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use hyperactor_config::NonZeroUsize;
    use serde::Deserialize;
    use serde::Serialize;
    use serde_multipart::PartCodec;
    use typeuri::Named;

    use super::*;
    use crate::channel::ChannelAddr;
    use crate::id::ActorId;
    use crate::id::Label;
    use crate::id::PortId;
    use crate::id::ProcId;

    fn test_port_ref() -> PortRef<String> {
        let proc_id = ProcId::singleton(Label::new("proc").unwrap());
        let actor_id = ActorId::singleton(Label::new("actor").unwrap(), proc_id);
        let port_id = PortId::new(actor_id, Port::from(7));
        let port_addr = PortAddr::new(port_id, ChannelAddr::Local(42).into());
        let mut port_ref = PortRef::<String>::attest(port_addr).unsplit();
        port_ref.return_undeliverable(false);
        port_ref
    }

    fn test_once_port_ref() -> OncePortRef<String> {
        let proc_id = ProcId::singleton(Label::new("proc").unwrap());
        let actor_id = ActorId::singleton(Label::new("actor").unwrap(), proc_id);
        let port_id = PortId::new(actor_id, Port::from(8));
        let port_addr = PortAddr::new(port_id, ChannelAddr::Local(43).into());
        let mut once_port_ref = OncePortRef::<String>::attest(port_addr).unsplit();
        once_port_ref.return_undeliverable(false);
        once_port_ref
    }

    fn test_idle_flush_port_ref() -> IdleFlushPortRef<String> {
        let proc_id = ProcId::singleton(Label::new("proc").unwrap());
        let actor_id = ActorId::singleton(Label::new("actor").unwrap(), proc_id);
        let port_id = PortId::new(actor_id, Port::from(9));
        let port_addr = PortAddr::new(port_id, ChannelAddr::Local(44).into());
        let mut port_ref = PortRef::<String>::attest_reducible(
            port_addr,
            Some(ReducerSpec {
                typehash: 123,
                builder_params: None,
            }),
            StreamingReducerOpts {
                max_update_interval: Some(Duration::from_millis(250)),
                initial_update_interval: Some(Duration::from_millis(5)),
            },
        )
        .unsplit()
        .into_idle_flush(IdleFlushReducerOpts {
            idle_timeout: Duration::from_millis(50),
            abandon_timeout: Duration::from_secs(30),
            expected_updates_per_destination: NonZeroUsize::new(2).expect("2 is non-zero"),
        });
        port_ref.return_undeliverable(false);
        port_ref
    }

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct PortRefEnvelope {
        port: PortRef<String>,
        seq: u64,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct IdleFlushPortRefEnvelope {
        port: IdleFlushPortRef<String>,
        seq: u64,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct OncePortRefEnvelope {
        port: OncePortRef<String>,
        seq: u64,
    }

    fn assert_same_port_ref(actual: &PortRef<String>, expected: &PortRef<String>) {
        let actual = actual.to_repr().unwrap();
        let expected = expected.to_repr().unwrap();
        assert_eq!(actual.port_addr, expected.port_addr);
        assert_eq!(actual.reducer_spec, expected.reducer_spec);
        assert_eq!(actual.streaming_opts, expected.streaming_opts);
        assert_eq!(actual.return_undeliverable, expected.return_undeliverable);
        assert_eq!(actual.unsplit, expected.unsplit);
    }

    fn assert_same_once_port_ref(actual: &OncePortRef<String>, expected: &OncePortRef<String>) {
        let actual = actual.to_repr().unwrap();
        let expected = expected.to_repr().unwrap();
        assert_eq!(actual.port_addr, expected.port_addr);
        assert_eq!(actual.reducer_spec, expected.reducer_spec);
        assert_eq!(actual.return_undeliverable, expected.return_undeliverable);
        assert_eq!(actual.unsplit, expected.unsplit);
    }

    fn assert_same_idle_flush_port_ref(
        actual: &IdleFlushPortRef<String>,
        expected: &IdleFlushPortRef<String>,
    ) {
        let actual = actual.to_repr().unwrap();
        let expected = expected.to_repr().unwrap();
        assert_eq!(actual.port_addr, expected.port_addr);
        assert_eq!(actual.reducer_spec, expected.reducer_spec);
        assert_eq!(actual.streaming_opts, expected.streaming_opts);
        assert_eq!(actual.reducer_opts, expected.reducer_opts);
        assert_eq!(actual.return_undeliverable, expected.return_undeliverable);
        assert_eq!(actual.unsplit, expected.unsplit);
    }

    #[test]
    fn test_port_ref_serde_multipart_part_codec() {
        let value = PortRefEnvelope {
            port: test_port_ref(),
            seq: 123,
        };

        let message = serde_multipart::serialize_bincode(&value).unwrap();
        assert_eq!(message.num_parts(), 1);
        assert_eq!(message.parts()[0].typehash(), Some(PortRefRepr::typehash()));

        let repr = message.parts()[0].deserialized::<PortRefRepr>().unwrap();
        assert_eq!(repr.port_addr, value.port.port_addr().clone());
        assert!(!repr.return_undeliverable);
        assert!(repr.unsplit);

        let deserialized: PortRefEnvelope = serde_multipart::deserialize_bincode(message).unwrap();
        assert_eq!(deserialized.seq, value.seq);
        assert_same_port_ref(&deserialized.port, &value.port);
    }

    #[test]
    fn test_idle_flush_port_ref_serde_multipart_part_codec() {
        let value = IdleFlushPortRefEnvelope {
            port: test_idle_flush_port_ref(),
            seq: 789,
        };

        let message = serde_multipart::serialize_bincode(&value).unwrap();
        assert_eq!(message.num_parts(), 1);
        assert_eq!(
            message.parts()[0].typehash(),
            Some(IdleFlushPortRefRepr::typehash())
        );

        let repr = message.parts()[0]
            .deserialized::<IdleFlushPortRefRepr>()
            .unwrap();
        let expected = value.port.to_repr().unwrap();
        assert_eq!(repr.port_addr, expected.port_addr);
        assert_eq!(repr.reducer_spec, expected.reducer_spec);
        assert_eq!(repr.streaming_opts, expected.streaming_opts);
        assert_eq!(repr.reducer_opts, expected.reducer_opts);
        assert_eq!(repr.return_undeliverable, expected.return_undeliverable);
        assert_eq!(repr.unsplit, expected.unsplit);

        let deserialized: IdleFlushPortRefEnvelope =
            serde_multipart::deserialize_bincode(message).unwrap();
        assert_eq!(deserialized.seq, value.seq);
        assert_same_idle_flush_port_ref(&deserialized.port, &value.port);
    }

    #[test]
    fn test_once_port_ref_serde_multipart_part_codec() {
        let value = OncePortRefEnvelope {
            port: test_once_port_ref(),
            seq: 789,
        };

        let message = serde_multipart::serialize_bincode(&value).unwrap();
        assert_eq!(message.num_parts(), 1);
        assert_eq!(
            message.parts()[0].typehash(),
            Some(OncePortRefRepr::typehash())
        );

        let repr = message.parts()[0]
            .deserialized::<OncePortRefRepr>()
            .unwrap();
        assert_eq!(repr.port_addr, value.port.port_addr().clone());
        assert!(!repr.return_undeliverable);
        assert!(repr.unsplit);

        let deserialized: OncePortRefEnvelope =
            serde_multipart::deserialize_bincode(message).unwrap();
        assert_eq!(deserialized.seq, value.seq);
        assert_same_once_port_ref(&deserialized.port, &value.port);
    }

    #[test]
    fn test_port_ref_regular_serde_uses_repr() {
        let value = PortRefEnvelope {
            port: test_port_ref(),
            seq: 456,
        };

        let encoded = bincode::serde::encode_to_vec(&value, bincode::config::standard()).unwrap();
        let (deserialized, len): (PortRefEnvelope, usize) =
            bincode::serde::decode_from_slice(&encoded, bincode::config::standard()).unwrap();

        assert_eq!(len, encoded.len());
        assert_eq!(deserialized.seq, value.seq);
        assert_same_port_ref(&deserialized.port, &value.port);
    }

    #[test]
    fn test_once_port_ref_regular_serde_uses_repr() {
        let value = OncePortRefEnvelope {
            port: test_once_port_ref(),
            seq: 1011,
        };

        let encoded = bincode::serde::encode_to_vec(&value, bincode::config::standard()).unwrap();
        let (deserialized, len): (OncePortRefEnvelope, usize) =
            bincode::serde::decode_from_slice(&encoded, bincode::config::standard()).unwrap();

        assert_eq!(len, encoded.len());
        assert_eq!(deserialized.seq, value.seq);
        assert_same_once_port_ref(&deserialized.port, &value.port);
    }
}
