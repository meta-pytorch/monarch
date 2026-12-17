/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Hyperactor is an actor system intended for managing large scale compute.
//!
//! # Actor data model
//!
//! Hyperactor is designed to support large scale (millions of nodes)
//! machine learning workloads where actor topologies communicate through
//! high fanout multicast messaging.
//!
//! Supporting this scale requires us to impose additional structure
//! at the level of the framework, so that we can efficiently refer to
//! _meshes_ of actors that implement the same worker runtimes.
//!
//! Similarly, Hyperactor must co-schedule actors in order to support
//! collective communicaton between actors.
//!
//! Hyperactor is organized into a hierarchy:
//!
//! * Each _proc_ represents a single actor runtime instance, and hosts
//!   zero or more actors.
//! * Actors are _spawned_ into procs, and assigned a global name.
//!   Actors spawned in this way are assigned a local PID (pid) of 0.
//!   Actors in turn can spawn local actors. These inherit the global pid
//!   of their parent, but receive a unique pid.
//!
//! This scheme confers several benefits:
//!
//! * Routing of messages can be performed by prefix. For example, we
//!   can identify the _proc_ of the actor and send the message to it,
//!   which can then in turn be routed locally.
//!
//! * We can represent meshes of actors in a uniform and compact way.
//!   This is the basis on which we implement efficient multicasting
//!   within the system.
//!
//!
//! | Entity    | Identifier                    |
//! |-----------|-------------------------------|
//! | Proc      | `addr,proc_name`              |
//! | Actor     | `addr,proc_name,name[pid]`    |

#![feature(anonymous_lifetime_in_impl_trait)]
#![feature(associated_type_defaults)]
#![feature(btree_cursors)]
#![feature(exact_size_is_empty)]
#![feature(impl_trait_in_assoc_type)]
#![feature(once_cell_try)]
#![feature(panic_update_hook)]
#![feature(type_alias_impl_trait)]
#![feature(trait_alias)]
#![deny(missing_docs)]

pub mod accum;
pub mod actor;
pub mod actor_local;
pub mod addr;
pub mod channel;
pub mod child_process;
pub mod client;
pub mod config;
pub mod context;
pub mod endpoint;
pub mod environment;
/// Gateway management for proc connectivity.
pub mod gateway;
pub mod id;
mod init;
pub mod introspect;
pub mod mailbox;
pub mod message;
pub mod metrics;
pub mod monitor;
pub mod ordering;
pub mod panic_handler;
mod parse;
pub mod port;
pub mod proc;
pub mod ref_;
pub mod remote;
pub mod runtime_identity;
pub(crate) mod sequenced;
mod signal_handler;
mod stdio_redirect;
pub mod subject;
pub mod supervision;
pub mod sync;
/// Test utilities.
pub mod testing;
pub mod time;
pub mod value_mesh;

#[cfg(fbcode_build)]
pub mod meta;

/// Re-exports of external crates used by hyperactor_macros codegen.
/// This module is not part of the public API and should not be used directly.
#[doc(hidden)]
pub mod internal_macro_support {
    pub use anyhow;
    pub use async_trait;
    pub use inventory;
    pub use opentelemetry;
    pub use paste::paste;
    pub use serde_json;
    pub use tracing;
    pub use typeuri;
}

pub use actor::Actor;
pub use actor::ActorGuard;
pub use actor::ActorHandle;
pub use actor::AnyActorGuard;
pub use actor::AnyActorHandle;
pub use actor::Handler;
pub use actor::HandlerInfo;
pub use actor::MessageStatusReporting;
pub use actor::RemoteHandles;
pub use actor::RemoteSpawn;
pub use actor_local::ActorLocal;
pub use addr::ActorAddr;
pub use addr::Addr;
pub use addr::AddrParseError;
pub use addr::Location;
pub use addr::PortAddr;
pub use addr::ProcAddr;
pub use client::Client;
pub use endpoint::Endpoint;
pub use endpoint::EndpointLocation;
pub use endpoint::RemoteEndpoint;
pub use environment::ActorEnvironment;
pub use environment::ActorEnvironmentError;
pub use gateway::Gateway;
#[doc(inline)]
pub use hyperactor_macros::HandleClient;
#[doc(inline)]
pub use hyperactor_macros::Handler;
#[doc(inline)]
pub use hyperactor_macros::RefClient;
#[doc(inline)]
pub use hyperactor_macros::behavior;
#[doc(inline)]
pub use hyperactor_macros::export;
#[doc(inline)]
pub use hyperactor_macros::handle;
#[doc(inline)]
pub use hyperactor_macros::instrument;
#[doc(inline)]
pub use hyperactor_macros::instrument_infallible;
pub use hyperactor_macros::observe_async;
pub use hyperactor_macros::observe_result;
#[doc(inline)]
pub use hyperactor_macros::spawnable;
#[doc(inline)]
pub use hyperactor_macros::uid;
pub use hyperactor_telemetry::declare_static_counter;
pub use hyperactor_telemetry::declare_static_gauge;
pub use hyperactor_telemetry::declare_static_histogram;
pub use hyperactor_telemetry::declare_static_timer;
pub use hyperactor_telemetry::key_value;
pub use hyperactor_telemetry::kv_pairs;
pub use id::ActorId;
pub use id::Id;
pub use id::Label;
pub use id::PortId;
pub use id::ProcId;
pub use id::Uid;
#[doc(inline)]
pub use init::initialize;
#[doc(inline)]
pub use init::initialize_with_current_runtime;
#[doc(inline)]
pub use init::initialize_with_log_prefix;
pub use mailbox::Data;
pub use mailbox::IdleFlushPortHandle;
pub use mailbox::Mailbox;
pub use mailbox::MailboxError;
pub use mailbox::Message;
pub use mailbox::OncePortHandle;
pub use mailbox::PortHandle;
pub use mailbox::PortReceiver;
pub use mailbox::RemoteMessage;
pub use monitor::ActorMonitor;
pub use monitor::ActorSupervisor;
pub use monitor::EndpointId;
pub use monitor::MonitorFailure;
pub use monitor::MonitorStatus;
pub use monitor::MonitorableEndpoint;
pub use monitor::SyntheticSupervision;
pub use port::ControlPort;
pub use port::Port;
pub use proc::Context;
pub use proc::Instance;
pub use proc::InstanceCell;
pub use proc::Proc;
pub use proc::StatusMessage;
pub use proc::TaggedStatus;
pub use proc::TerminalStatus;
pub use proc::WeakProc;
pub use ref_::ActorRef;
pub use ref_::IdleFlushPortRef;
#[doc(hidden)]
pub use ref_::IdleFlushPortRefRepr;
pub use ref_::OncePortRef;
#[doc(hidden)]
pub use ref_::OncePortRefRepr;
pub use ref_::PortRef;
#[doc(hidden)]
pub use ref_::PortRefRepr;
pub use remote::Accepts;
/// Rank or position index used by distributed mesh helpers.
pub type Index = usize;
#[doc(inline)]
pub use signal_handler::SignalCleanupGuard;
#[doc(inline)]
pub use signal_handler::SignalDisposition;
#[doc(inline)]
pub use signal_handler::query_signal_disposition;
#[doc(inline)]
pub use signal_handler::register_signal_cleanup;
#[doc(inline)]
pub use signal_handler::register_signal_cleanup_scoped;
#[doc(inline)]
pub use signal_handler::sigpipe_disposition;
#[doc(inline)]
pub use signal_handler::unregister_signal_cleanup;

/// Serve the current gateway on the provided channel address.
pub fn serve(
    addr: channel::ChannelAddr,
) -> Result<gateway::GatewayServeHandle, channel::ChannelError> {
    Gateway::current().serve(addr)
}

/// Spawn a root actor with a fresh uid labeled from the actor type on the current proc.
pub fn spawn<A: Actor>(actor: A) -> ActorHandle<A> {
    Proc::current().spawn(actor)
}

/// Spawn a root actor with a fresh uid carrying a display label on the current proc.
pub fn spawn_with_label<A: Actor>(label: &str, actor: A) -> ActorHandle<A> {
    Proc::current().spawn_with_label(label, actor)
}

/// Spawn a root actor using an explicit uid on the current proc.
pub fn spawn_with_uid<A: Actor>(uid: Uid, actor: A) -> anyhow::Result<ActorHandle<A>> {
    Proc::current().spawn_with_uid(uid, actor)
}

/// Create a client actor on the current proc.
pub fn client(label: &str) -> Client {
    Proc::current().client(label)
}

mod private {
    /// Public trait in a private module for sealing traits within this crate:
    /// [Sealed trait pattern](https://rust-lang.github.io/api-guidelines/future-proofing.html#sealed-traits-protect-against-downstream-implementations-c-sealed).
    pub trait Sealed {}

    // These two implement context capabilities:
    impl<A: crate::Actor> Sealed for crate::proc::Instance<A> {}
    impl<A: crate::Actor> Sealed for &crate::proc::Instance<A> {}
    impl<A: crate::Actor> Sealed for crate::proc::Context<'_, A> {}
    impl<A: crate::Actor> Sealed for &crate::proc::Context<'_, A> {}
    impl Sealed for crate::client::Client {}
    impl Sealed for &crate::client::Client {}
    impl Sealed for crate::mailbox::Mailbox {}
    impl Sealed for &crate::mailbox::Mailbox {}
    impl<A: crate::Actor> Sealed for &crate::actor::ActorHandle<A> {}
    impl<M: crate::Message> Sealed for &crate::mailbox::PortHandle<M> {}
    impl<M: crate::Message> Sealed for crate::mailbox::OncePortHandle<M> {}
    impl<A: crate::actor::Referable> Sealed for &crate::ref_::ActorRef<A> {}
    impl<M: crate::RemoteMessage> Sealed for &crate::ref_::IdleFlushPortRef<M> {}
    impl<M: crate::RemoteMessage> Sealed for &crate::ref_::PortRef<M> {}
    impl<M: crate::RemoteMessage> Sealed for crate::ref_::OncePortRef<M> {}
}
