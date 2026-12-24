/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Host-mesh attach and lifecycle.
//!
//! ## Worker attachment
//!
//! A worker runs a [`HostAgent`] to manage its processes. Monarch's Rust
//! worker loop (`prepare_worker_loop` in `monarch_hyperactor/src/bootstrap.rs`)
//! calls [`host_for_attach`](crate::bootstrap::host_for_attach) to start
//! the host and spawn its agent.
//!
//! The agent owns the rendezvous state and matches attach requests with
//! offers. The worker loop uses an [`AttachOffers`](host_agent::AttachOffers)
//! handle to put an offer in the agent's mailbox. The offer carries the
//! agent's own actor reference, which goes to the attaching actor on a
//! match. The worker loop calls `accept` once at startup and again after
//! each pairing.
//!
//! Before spawning the agent, `host_for_attach` gives it a one-shot sender
//! for `AttachOffers`. In `HostAgent`'s `Actor::init`, the agent uses its
//! own `ActorHandle` to open the rendezvous and sends the resulting
//! `AttachOffers` through the channel. `host_for_attach` receives it and
//! returns it in `OfferedHost` to the Rust worker loop. An agent started
//! without the sender, as for a mesh-allocated host, opens the rendezvous
//! and closes it at once.
//!
//! On the attaching side, [`HostMesh::attach`] sends the calling actor's
//! address in a connection request to every worker's agent. Once every
//! worker has paired, `attach` sends the configuration and waits for each
//! agent to acknowledge it.
//!
//! The agent accepts the address in the connection request without verifying
//! the calling actor's identity. Anyone who can reach the agent can still
//! send it messages directly.
//!
//! ## Worker attachment invariants (HM-*)
//!
//! These are the load-bearing semantic contracts of `HostMesh::attach()`
//! and `HostMeshRef::push_config()`. They describe what callers may
//! rely on; they do not pin specific mechanisms (the current
//! implementation chooses a particular send path, error taxonomy, and
//! timeout shape — those are not invariants and may evolve).
//!
//! - **HM-1 (attach-complete).** If `HostMesh::attach()` returns `Ok`,
//!   every host paired and installed the client's propagatable config
//!   snapshot.
//!
//! - **HM-2 (attach-fails-closed).** If pairing or the config push fails
//!   on any host, `HostMesh::attach()` returns `Err`. It must not return a
//!   partially-configured mesh as success. A pairing failure pushes no
//!   configuration.
//!
//! - **HM-3 (request delivery failures).** If a pairing or configuration
//!   request cannot reach a worker, the caller gets a structured error
//!   from `attach()` or `push_config()`. The failed request must stay
//!   off the calling actor's `Undeliverable<MessageEnvelope>` channel.
//!   `connect` turns off undeliverable returns for its `Connect` and
//!   `CancelConnect` messages (RDV-8). The caller decides how to handle
//!   the error.
//!
//! - **HM-4 (one error entry per failed host).** Each entry gives the
//!   host's full service proc address and says which step failed
//!   (pairing or configuration) and whether it timed out. The full
//!   address includes any gateway route, so hosts behind the same gateway
//!   stay distinct. In the error message, each host gets one line that
//!   starts with its core channel address. Python's `AttachError` exposes
//!   the timeout flag so callers can decide whether to retry. The Rust
//!   error variants can change as long as these details remain available.
//!
//! - **HM-5 (when a worker accepts an attach).** A worker can pair only
//!   if it was started for attach and shutdown hasn't begun. Each pairing
//!   takes one offer posted through the host's `AttachOffers`, as the
//!   worker loop posts them. In either case where pairing
//!   is unavailable, the agent refuses each attach request it handles.
//!   While the agent finishes shutting down, it stops its children and
//!   flushes its gateway before handling any more messages. If the caller
//!   gets no reply by its deadline, attach reports a pairing timeout.
//!
//! - **HM-6 (use the location the caller dialed).** After attachment, the
//!   mesh sends messages to each agent at the same location the caller
//!   used to reach it during pairing.

#![allow(clippy::result_large_err)]

use hyperactor::ActorRef;
use hyperactor::Endpoint as _;
use hyperactor::Gateway;
use hyperactor::Handler;
use hyperactor::accum::IdleFlushReducerOpts;
use hyperactor::actor::ActorStatus;
use hyperactor::channel::ChannelTransport;
use hyperactor::id::Label;
use hyperactor::id::Uid;
use hyperactor_cast::cast_actor::CastActor;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::NonZeroUsize;
use hyperactor_config::attrs::declare_attrs;
use hyperactor_remote::rendezvous;
use hyperactor_remote::rendezvous::AddressError;
use hyperactor_remote::rendezvous::ConnectError;
use hyperactor_remote::rendezvous::RendezvousAddr;
use ndslice::view::CollectMeshExt;

use crate::mesh_admin::MeshAdminAgent;
use crate::mesh_admin::MeshAdminMessageClient;
use crate::supervision::MeshFailure;

pub mod host_agent;

use std::collections::HashSet;
use std::ops::Deref;
use std::ops::DerefMut;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use hyperactor::ActorId;
use hyperactor::Location;
use hyperactor::ProcAddr;
use hyperactor::channel::ChannelAddr;
use hyperactor::context;
use hyperactor_cast::cast_actor::CAST_ACTOR_NAME;
use ndslice::Extent;
use ndslice::Region;
use ndslice::ViewExt;
use ndslice::extent;
use ndslice::view;
use ndslice::view::Ranked;
use ndslice::view::RegionParseError;
use serde::Deserialize;
use serde::Serialize;
use tracing::Instrument;
use typeuri::Named;

use crate::ActorMeshRef;
use crate::Bootstrap;
use crate::ProcMesh;
use crate::ValueMesh;
use crate::actor_mesh::notify_mesh_created;
use crate::bootstrap::BootstrapCommand;
use crate::bootstrap::BootstrapProcManager;
use crate::bootstrap::HostBootstrapReady;
use crate::bootstrap::ProcBind;
use crate::host::Host;
use crate::host::LocalProcManager;
use crate::host::SERVICE_PROC_NAME;
use crate::host::service_proc_id;
pub use crate::host_mesh::host_agent::HostAgent;
use crate::host_mesh::host_agent::HostAttachProtocol;
use crate::host_mesh::host_agent::ProcManagerSpawnFn;
use crate::host_mesh::host_agent::ProcState;
use crate::mesh_controller::ProcMeshController;
use crate::mesh_id::ActorMeshId;
use crate::mesh_id::HostMeshId;
use crate::mesh_id::ProcMeshId;
use crate::mesh_id::ResourceId;
use crate::proc_agent::ProcAgent;
use crate::proc_mesh::ProcMeshRef;
use crate::resource;
use crate::resource::GetRankStatus;
use crate::resource::RankedValues;
use crate::resource::Status;
use crate::resource::WaitRankStatusClient;
use crate::transport::DEFAULT_TRANSPORT;

/// Actor name for `ProcMeshController` when spawned as a named child.
pub const PROC_MESH_CONTROLLER_NAME: &str = "proc_mesh_controller";

declare_attrs! {
    /// The maximum idle time between updates while spawning proc
    /// meshes.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_PROC_SPAWN_MAX_IDLE".to_string()),
        Some("mesh_proc_spawn_max_idle".to_string()),
    ))
    pub attr PROC_SPAWN_MAX_IDLE: Duration = Duration::from_secs(30);

    /// The maximum idle time between updates while stopping proc
    /// meshes.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_PROC_STOP_MAX_IDLE".to_string()),
        Some("proc_stop_max_idle".to_string()),
    ))
    pub attr PROC_STOP_MAX_IDLE: Duration = Duration::from_secs(30);

    /// The maximum idle time between updates while querying host meshes
    /// for their proc states.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_GET_PROC_STATE_MAX_IDLE".to_string()),
        Some("get_proc_state_max_idle".to_string()),
    ))
    pub attr GET_PROC_STATE_MAX_IDLE: Duration = Duration::from_mins(1);
}

fn into_dial_location(location: Location) -> Location {
    match location {
        Location::Addr(addr) => addr.into_dial_addr().into(),
        Location::Via(uid, inner) => into_dial_location(*inner).with_via(uid),
    }
}

pub(crate) fn host_agent_ref(service_proc: ProcAddr) -> ActorRef<HostAgent> {
    assert!(
        service_proc.uid().is_instance(),
        "host service proc must have an instance id"
    );
    let service_proc = ProcAddr::new(
        service_proc.id().clone(),
        into_dial_location(service_proc.location().clone()),
    );
    ActorRef::attest(service_proc.actor_addr(host_agent::HOST_MESH_AGENT_ACTOR_NAME))
}

fn named_proc_on_host(agent: &ActorRef<HostAgent>, id: &ResourceId) -> ProcAddr {
    let location = agent
        .actor_addr()
        .proc_addr()
        .location()
        .clone()
        .append_via(id.uid().clone());
    id.proc_addr(location)
}

/// Per-host failure modes for the attach-time config push.
///
/// **Implementation detail of [`ConfigPushError`].** The variant
/// taxonomy is *not* part of HM-4 or any other invariant — HM-4
/// commits to per-host *identity* in the error, not to a specific
/// menu of failure subtypes. The variant set may grow, shrink, or be
/// reshaped without changing the contract; tests should not pin to a
/// specific variant unless the fixture deterministically guarantees
/// it. Whether a failure timed out, [`ConfigPushFailure::is_timeout`],
/// is contract: Python's `AttachError` reports it.
#[derive(Debug, thiserror::Error)]
pub enum ConfigPushFailure {
    /// Synchronous send failure (e.g. the request port refused the
    /// post). The error is preserved for triage.
    #[error("send failed: {0}")]
    SendFailed(#[source] Box<hyperactor::mailbox::MailboxSenderError>),

    /// The collective cast failed before the caller observed the
    /// acknowledgement barrier.
    #[error("cast failed: {0}")]
    CastFailed(String),

    /// The awaited reply did not arrive within
    /// `MESH_ATTACH_CONFIG_TIMEOUT`. With request-bounce suppression
    /// (HM-3 mechanism), this is the dominant failure mode for an
    /// unreachable host: the channel-side `BrokenLink` is logged at
    /// debug from `MailboxClient`'s buffer task; the contract surface
    /// is just "did not reply in time".
    #[error("reply timed out after MESH_ATTACH_CONFIG_TIMEOUT")]
    ReplyTimedOut,

    /// The reply receiver closed before any value arrived (sender
    /// side dropped, or the local mailbox tore down).
    #[error("reply channel closed before reply")]
    ReplyChannelClosed,
}

impl ConfigPushFailure {
    /// Whether the host never acknowledged before
    /// `MESH_ATTACH_CONFIG_TIMEOUT` ran out. A reply channel that closes
    /// first is reported the same way. This is contract (HM-4); the variant
    /// set is not.
    pub fn is_timeout(&self) -> bool {
        matches!(self, Self::ReplyTimedOut)
    }
}

/// The hosts that didn't acknowledge the configuration, in rank order, each
/// with the timeout cause. `missing` says, per rank, whether that rank's
/// acknowledgement never arrived.
fn unacknowledged_hosts(
    hosts: &[(ChannelAddr, ProcAddr)],
    missing: impl IntoIterator<Item = bool>,
) -> Vec<(ChannelAddr, ProcAddr, ConfigPushFailure)> {
    hosts
        .iter()
        .zip(missing)
        .filter(|(_, missing)| *missing)
        .map(|((host_addr, proc_addr), _)| {
            (
                host_addr.clone(),
                proc_addr.clone(),
                ConfigPushFailure::ReplyTimedOut,
            )
        })
        .collect()
}

/// Aggregated `attach()` config-push failure surface — one entry per
/// host that didn't acknowledge installation.
///
/// HM-4: per-host identity is preserved so callers can act per-host.
/// Each entry names the host by its channel address, which the message
/// prints, and by its service proc's full address, which keeps any `Via`
/// route so two hosts behind one gateway stay distinct. The per-host
/// cause is a `ConfigPushFailure`
/// (taxonomy is implementation-detail; see the type's doc).
#[derive(Debug)]
pub struct ConfigPushError {
    /// One entry per host whose config push didn't succeed: its channel
    /// address, its service proc's full address, and the cause.
    pub failures: Vec<(ChannelAddr, ProcAddr, ConfigPushFailure)>,
}

impl std::fmt::Display for ConfigPushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "config push failed during attach on {} host(s):",
            self.failures.len()
        )?;
        for (host, _, failure) in &self.failures {
            write!(f, "\n  - {}: {}", host, failure)?;
        }
        Ok(())
    }
}

impl std::error::Error for ConfigPushError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // Per-host causes are surfaced through `Display`. A single
        // top-level `source()` would arbitrarily pick one host's
        // cause and obscure the others.
        None
    }
}

/// Per-host failure modes for the attach-time pairing.
///
/// [`PairingError`] identifies the failed host and says that pairing was
/// the step that failed. [`PairingFailure::is_timeout`] tells callers
/// whether the host timed out. HM-4 guarantees those details. The enum
/// variants can change as the implementation evolves.
#[derive(Debug, thiserror::Error)]
pub enum PairingFailure {
    /// The agent's address isn't a usable rendezvous address, so no request
    /// was posted.
    #[error("{0}")]
    Address(AddressError),

    /// No reply came, or the agent refused or expired the request.
    #[error("{0}")]
    Connect(ConnectError),
}

impl PairingFailure {
    /// Whether the pairing ran out of time: the attach deadline passed, even
    /// before anything was sent, or the agent's rendezvous ended the wait. A
    /// refusal and an address error never count, whatever their text says.
    /// This is contract (HM-4); the variant set is not.
    pub fn is_timeout(&self) -> bool {
        matches!(
            self,
            Self::Connect(ConnectError::TimedOut | ConnectError::Expired)
        )
    }
}

/// Lists the hosts that failed to pair during [`HostMesh::attach`] (HM-4).
///
/// Like a configuration error, the message prints one line per failed
/// host, starting with the host's core channel address.
#[derive(Debug)]
pub struct PairingError {
    /// The full service proc address and cause for each failed host.
    /// The address includes any gateway route, so hosts behind the same
    /// gateway stay distinct.
    pub failures: Vec<(ProcAddr, PairingFailure)>,
}

impl std::fmt::Display for PairingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pairing failed during attach on {} host(s) before MESH_ATTACH_CONFIG_TIMEOUT:",
            self.failures.len()
        )?;
        for (host, failure) in &self.failures {
            write!(f, "\n  - {}: {}: {}", host.addr(), host, failure)?;
        }
        Ok(())
    }
}

impl std::error::Error for PairingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // As for `ConfigPushError`: per-host causes are in `Display`.
        None
    }
}

/// The first phase of [`HostMesh::attach`]. Every worker must pair before
/// `attach` sends configuration to any of them (HM-2, HM-5).
///
/// Use each service proc address to find its host agent and connect to it
/// with the calling actor's address. Start the attempts concurrently under
/// one deadline set by `MESH_ATTACH_CONFIG_TIMEOUT`. Each request asks its
/// agent to hold it for the time left when the request is sent.
///
/// If any pairings fail, return a `PairingError` naming each failed host.
async fn pair_with_hosts(
    cx: &impl context::Actor,
    service_procs: &[ProcAddr],
) -> crate::Result<()> {
    if service_procs.is_empty() {
        return Ok(());
    }
    let timeout = hyperactor_config::global::get(crate::config::MESH_ATTACH_CONFIG_TIMEOUT);
    let deadline = tokio::time::Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| {
            crate::Error::ConfigurationError(anyhow::anyhow!(
                "MESH_ATTACH_CONFIG_TIMEOUT {timeout:?} is too long to schedule"
            ))
        })?;
    let client = cx.instance().self_addr();
    let pairings = service_procs.iter().map(|service_proc| async move {
        let agent = host_agent_ref(service_proc.clone());
        let host = agent.actor_addr().proc_addr();
        // A bare worker URL has already been resolved to a service proc ID
        // at the location the caller dialed. The host agent has a fixed name
        // in that proc, so the caller can derive its rendezvous address here.
        // The worker publishes no separate rendezvous address.
        let address = match RendezvousAddr::try_from(agent.actor_addr().clone()) {
            Ok(address) => address,
            Err(error) => return Some((host, PairingFailure::Address(error))),
        };
        // Connect to the worker's agent, offering the calling actor's
        // address in exchange for the agent's reference. `HostMesh::attach`
        // builds the mesh with the locations we dialed (HM-6), so keep only
        // the failures here.
        rendezvous::connect::<HostAttachProtocol>(cx, &address, client.clone(), deadline)
            .await
            .err()
            .map(|error| (host, PairingFailure::Connect(error)))
    });
    // Run every attempt concurrently and wait for all of them so an error
    // can name every worker that failed to pair.
    let failures: Vec<_> = futures::future::join_all(pairings)
        .await
        .into_iter()
        .flatten()
        .collect();
    if failures.is_empty() {
        return Ok(());
    }
    Err(PairingError { failures }.into())
}

/// An owned mesh of hosts.
///
/// # Lifecycle
/// `HostMesh` owns host lifecycles. Callers **must** invoke
/// [`HostMesh::shutdown`] for deterministic teardown.
///
/// In tests and production, prefer explicit shutdown to guarantee
/// that host agents drop their `BootstrapProcManager`s and that all
/// child procs are reaped. You can use `shutdown_guard` to get a wrapper
/// which will try to do a best-effort shutdown on Drop.
pub struct HostMesh {
    id: HostMeshId,
    extent: Extent,
    current_ref: HostMeshRef,
    /// Whether [`HostMeshShutdownGuard`] should attempt best-effort shutdown
    /// on drop. `stop()` intentionally keeps hosts alive, so it disables this.
    shutdown_on_drop: bool,
}

impl HostMesh {
    /// Emit a telemetry event for this host mesh creation.
    fn notify_created(&self) {
        let name_str = self.id.to_string();
        let mesh_id_hash = hyperactor_telemetry::hash_to_u64(&self.id);

        notify_mesh_created(
            hyperactor_telemetry::MeshEvent {
                id: mesh_id_hash,
                timestamp: std::time::SystemTime::now(),
                class: "Host".to_string(),
                given_name: self
                    .id
                    .display_label()
                    .map(|l| l.as_str())
                    .unwrap_or("unnamed")
                    .to_string(),
                full_name: name_str,
                shape_json: serde_json::to_string(&self.extent).unwrap_or_default(),
                parent_mesh_id: None,
                parent_view_json: None,
            },
            self.current_ref
                .host_agent_mesh
                .values()
                .enumerate()
                .map(|(rank, actor)| (rank, actor.actor_addr().clone(), None)),
        );
    }

    /// Bring up a local single-host mesh and, in the launcher
    /// process, return a `HostMesh` handle for it.
    ///
    /// There are two execution modes:
    ///
    /// - bootstrap-child mode: if `Bootstrap::get_from_env()` says
    ///   this process was launched as a bootstrap child, we call
    ///   `boot.bootstrap().await`, which hands control to the
    ///   bootstrap logic for this process (as defined by the
    ///   `BootstrapCommand` the parent used to spawn it). if that
    ///   call returns, we log the error and terminate. this branch
    ///   does not produce a `HostMesh`.
    ///
    /// - launcher mode: otherwise, we are the process that is setting
    ///   up the mesh. we create a `Host`, spawn a `HostAgent` in
    ///   it, and build a single-host `HostMesh` around that. that
    ///   `HostMesh` is returned to the caller.
    ///
    /// This API is intended for tests, examples, and local bring-up,
    /// not production.
    ///
    /// TODO: fix up ownership
    pub async fn local() -> crate::Result<HostMesh> {
        Self::local_with_bootstrap(BootstrapCommand::current()?).await
    }

    /// Same as [`local`](Self::local), but the caller supplies the
    /// `BootstrapCommand` instead of deriving it from the current
    /// process.
    ///
    /// The provided `bootstrap_cmd` is used when spawning bootstrap
    /// children and determines the behavior of
    /// `boot.bootstrap().await` in those children.
    pub async fn local_with_bootstrap(bootstrap_cmd: BootstrapCommand) -> crate::Result<HostMesh> {
        if let Ok(Some(boot)) = Bootstrap::get_from_env() {
            let result = boot.bootstrap().await;
            if let Err(err) = result {
                tracing::error!("failed to bootstrap local host mesh process: {}", err);
            }
            std::process::exit(1);
        }

        let addr = hyperactor_config::global::get_cloned(DEFAULT_TRANSPORT).binding_addr();

        let gateway = Gateway::new();
        let manager = BootstrapProcManager::new(bootstrap_cmd, gateway.clone())?;
        let host = Host::new_with_gateway(
            manager,
            ProcAddr::new(service_proc_id(), addr.into()),
            None,
            gateway,
            None,
        )
        .await?;
        let addr = host.system_proc().proc_addr();
        let system_proc = host.system_proc().clone();
        let host_mesh_agent = system_proc
            .spawn_bound_with_uid(
                Uid::singleton(Label::new(host_agent::HOST_MESH_AGENT_ACTOR_NAME).unwrap()),
                HostAgent::new_process(host, None),
            )
            .map_err(crate::Error::SingletonActorSpawnError)?;
        HostAgent::wait_initialized(&host_mesh_agent).await?;
        system_proc
            .spawn_bound_with_uid(
                Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                CastActor::default(),
            )
            .map_err(crate::Error::SingletonActorSpawnError)?;

        let host_mesh_ref = HostMeshRef::new(
            HostMeshId::instance(Label::new("local").unwrap()),
            extent!(hosts = 1).into(),
            vec![addr],
        )?;
        Ok(HostMesh::take(host_mesh_ref))
    }

    /// Create a local in-process host mesh where all procs run in the
    /// current OS process.
    ///
    /// Unlike [`local`](Self::local) which spawns child processes
    /// for each proc,
    /// this method uses [`LocalProcManager`] to run everything
    /// in-process. This makes all actors visible in the admin tree
    /// (useful for debugging with the TUI).
    ///
    /// This API is intended for tests, examples, and debugging.
    pub async fn local_in_process() -> crate::Result<HostMesh> {
        let addr = hyperactor_config::global::get_cloned(DEFAULT_TRANSPORT).binding_addr();
        Ok(HostMesh::take(Self::local_n_in_process(vec![addr]).await?))
    }

    /// Create a local in-process host mesh with multiple hosts, where
    /// all procs run in the current OS process using [`LocalProcManager`].
    ///
    /// Each address in `host_addrs` becomes a separate host. The resulting
    /// mesh has `extent!(hosts = host_addrs.len())`.
    ///
    /// This API is intended for unit tests that need a multi-host mesh
    /// within a single process.
    pub(crate) async fn local_n_in_process(
        host_addrs: Vec<ChannelAddr>,
    ) -> crate::Result<HostMeshRef> {
        let n = host_addrs.len();
        let mut in_process_host_addrs = Vec::with_capacity(n);
        for host_addr in host_addrs {
            in_process_host_addrs.push(Self::create_in_process_host(host_addr).await?);
        }
        HostMeshRef::new(
            HostMeshId::instance(Label::new("local").unwrap()),
            extent!(hosts = n).into(),
            in_process_host_addrs,
        )
    }

    /// Create a single in-process host at the given address, returning
    /// its service proc address.
    async fn create_in_process_host(addr: ChannelAddr) -> crate::Result<ProcAddr> {
        let spawn: ProcManagerSpawnFn =
            Box::new(|proc| Box::pin(std::future::ready(ProcAgent::boot_v1(proc, None))));
        let manager = LocalProcManager::new(spawn);
        let host = Host::new_with_gateway(
            manager,
            ProcAddr::new(service_proc_id(), addr.into()),
            None,
            Gateway::new(),
            None,
        )
        .await?;
        let addr = host.system_proc().proc_addr();
        let system_proc = host.system_proc().clone();
        let host_mesh_agent = system_proc
            .spawn_bound_with_uid(
                Uid::singleton(Label::new(host_agent::HOST_MESH_AGENT_ACTOR_NAME).unwrap()),
                HostAgent::new_local(host),
            )
            .map_err(crate::Error::SingletonActorSpawnError)?;
        HostAgent::wait_initialized(&host_mesh_agent).await?;

        system_proc
            .spawn_bound_with_uid(
                Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
                CastActor::default(),
            )
            .map_err(crate::Error::SingletonActorSpawnError)?;

        Ok(addr)
    }

    /// Create a new process-based host mesh. Each host is represented by a local process,
    /// which manages its set of procs. This is not a true host mesh the sense that each host
    /// is not independent. The intent of `process` is for testing, examples, and experimentation.
    ///
    /// The bootstrap command is used to bootstrap both hosts and processes, thus it should be
    /// a command that reaches [`crate::bootstrap_or_die`]. `process` is itself a valid bootstrap
    /// entry point; thus using `BootstrapCommand::current` works correctly as long as `process`
    /// is called early in the lifecycle of the process and reached unconditionally.
    ///
    /// TODO: thread through ownership
    pub async fn process(extent: Extent, command: BootstrapCommand) -> crate::Result<HostMesh> {
        if let Ok(Some(boot)) = Bootstrap::get_from_env() {
            let result = boot.bootstrap().await;
            if let Err(err) = result {
                tracing::error!("failed to bootstrap process host mesh process: {}", err);
            }
            std::process::exit(1);
        }

        let bind_spec = hyperactor_config::global::get_cloned(DEFAULT_TRANSPORT);
        let mut host_addrs = Vec::with_capacity(extent.num_ranks());
        let mut ready = Vec::with_capacity(extent.num_ranks());
        for _ in 0..extent.num_ranks() {
            let addr = ProcAddr::instance(bind_spec.binding_addr(), SERVICE_PROC_NAME);
            let callback = HostBootstrapReady::new(addr.addr().clone())?;
            let bootstrap = Bootstrap::Host {
                addr: addr.clone(),
                callback_addr: callback.callback_addr(),
                command: Some(command.clone()),
                config: Some(hyperactor_config::global::attrs()),
                exit_on_shutdown: false,
            };

            let mut cmd = command.new();
            bootstrap.to_env(&mut cmd);
            cmd.spawn()?;
            host_addrs.push(addr);
            ready.push(callback);
        }
        for callback in ready {
            callback.wait().await?;
        }

        let host_mesh_ref = HostMeshRef::new(
            HostMeshId::instance(Label::new("process").unwrap()),
            extent.into(),
            host_addrs,
        )?;
        Ok(HostMesh::take(host_mesh_ref))
    }
    /// Take ownership of an existing host mesh reference.
    ///
    /// Consumes the `HostMeshRef` and returns an owned `HostMesh` that assumes
    /// lifecycle responsibility for those hosts.
    pub fn take(mesh: HostMeshRef) -> Self {
        let id = mesh.id.clone();
        let extent = mesh.region().extent().clone();

        let result = Self {
            current_ref: mesh,
            id,
            extent,
            shutdown_on_drop: true,
        };
        result.notify_created();
        result
    }

    /// Attach to workers that are already running using the "simple bootstrap"
    /// protocol.
    ///
    /// First pair with each worker's host agent. The calling actor offers its
    /// own address in exchange for a reference to the agent. Each pairing
    /// takes one offer posted through the host's `AttachOffers`, as the
    /// worker loop posts them.
    ///
    /// Once all workers have paired, build the mesh using the locations the
    /// caller dialed. Take a snapshot of the configuration marked for
    /// propagation and send it to each agent as `Source::ClientOverride`.
    ///
    /// Return the owned `HostMesh` once every agent confirms it installed
    /// the configuration. A failure in either phase returns an error.
    /// If pairing fails, `attach` sends no configuration (HM-1 through HM-6).
    pub async fn attach(
        cx: &impl context::Actor,
        id: HostMeshId,
        addresses: Vec<ProcAddr>,
    ) -> crate::Result<Self> {
        pair_with_hosts(cx, &addresses).await?;
        let mesh_ref = HostMeshRef::from_hosts(id, addresses);
        let config = hyperactor_config::global::propagatable_attrs();
        mesh_ref.push_config(cx, config).await?;
        Ok(Self::take(mesh_ref))
    }

    /// Request a clean shutdown of all hosts owned by this
    /// `HostMesh`.
    ///
    /// Uses a two-phase approach:
    /// 1. Cast `DrainHost` and wait for every host to finish draining
    ///    its user procs while networking stays alive.
    /// 2. Cast `ShutdownHost` and wait for every host to acknowledge
    ///    that its local shutdown handler has completed.
    #[hyperactor::instrument(fields(host_mesh=self.id.to_string()))]
    pub async fn shutdown(&mut self, cx: &impl hyperactor::context::Actor) -> anyhow::Result<()> {
        let t0 = std::time::Instant::now();
        tracing::info!(name = "HostMeshStatus", status = "Shutdown::Attempt");

        // Phase 1: terminate all user procs while service infrastructure stays
        // alive so forwarder flushes can complete across hosts.
        if let Err(e) = self.current_ref.cast_drain(cx, None).await {
            tracing::warn!(
                name = "HostMeshStatus",
                status = "Shutdown::Drain::Failed",
                drain_ms = t0.elapsed().as_millis(),
                error = %e,
                "failed to cast DrainHost barrier"
            );
        }
        let drain_ms = t0.elapsed().as_millis();

        // Phase 2: request host shutdown once the drain barrier has cleared.
        let t1 = std::time::Instant::now();
        let shutdown_result = self.current_ref.cast_shutdown(cx).await;
        let shutdown_ack_ms = t1.elapsed().as_millis();
        let total_ms = t0.elapsed().as_millis();
        if let Err(e) = shutdown_result {
            tracing::warn!(
                name = "HostMeshStatus",
                status = "Shutdown::Ack::Failed",
                drain_ms,
                shutdown_ack_ms,
                total_ms,
                error = %e,
                "failed waiting for ShutdownHost acknowledgment barrier"
            );
        } else {
            tracing::info!(
                name = "HostMeshStatus",
                status = "Shutdown::Success",
                drain_ms,
                shutdown_ack_ms,
                total_ms
            );
        }

        self.shutdown_on_drop = false;
        Ok(())
    }

    /// Consumes and wraps this HostMesh with a HostMeshShutdownGuard, which will
    /// ensure shutdown is run on Drop.
    pub fn shutdown_guard(self) -> HostMeshShutdownGuard {
        HostMeshShutdownGuard(self)
    }

    /// Stop all hosts owned by this `HostMesh`, draining user procs
    /// but keeping worker processes and their sockets alive for
    /// reconnection.
    ///
    /// After `stop`, the same worker addresses can be passed to
    /// [`HostMesh::attach`] to create a new mesh.
    #[hyperactor::instrument(fields(host_mesh=self.id.to_string()))]
    pub async fn stop(&mut self, cx: &impl hyperactor::context::Actor) -> anyhow::Result<()> {
        let t0 = std::time::Instant::now();
        tracing::info!(name = "HostMeshStatus", status = "Stop::Attempt");

        let result = self.current_ref.cast_drain(cx, Some(self.id.clone())).await;
        let total_ms = t0.elapsed().as_millis();
        match result {
            Ok(()) => {
                tracing::info!(name = "HostMeshStatus", status = "Stop::Success", total_ms,);
            }
            Err(e) => tracing::warn!(
                name = "HostMeshStatus",
                status = "Stop::Drain::Failed",
                total_ms,
                error = %e,
                "failed waiting for DrainHost acknowledgment barrier"
            ),
        }

        // Defuse the Drop impl so it doesn't send ShutdownHost to hosts we
        // intentionally kept alive.
        self.shutdown_on_drop = false;

        Ok(())
    }
}

impl HostMesh {
    /// Set the bootstrap command on the underlying `HostMeshRef`,
    /// so that future `spawn` calls use it. Unlike
    /// `HostMeshRef::with_bootstrap` this mutates in place,
    /// preserving ownership.
    pub fn set_bootstrap(&mut self, cmd: BootstrapCommand) {
        self.current_ref = self.current_ref.clone().with_bootstrap(cmd);
    }
}

impl Deref for HostMesh {
    type Target = HostMeshRef;

    fn deref(&self) -> &Self::Target {
        &self.current_ref
    }
}

impl AsRef<HostMeshRef> for HostMesh {
    fn as_ref(&self) -> &HostMeshRef {
        self
    }
}

impl AsRef<HostMeshRef> for HostMeshRef {
    fn as_ref(&self) -> &HostMeshRef {
        self
    }
}

/// Wrapper around HostMesh that runs shutdown on Drop.
pub struct HostMeshShutdownGuard(pub HostMesh);

impl Deref for HostMeshShutdownGuard {
    type Target = HostMesh;

    fn deref(&self) -> &HostMesh {
        &self.0
    }
}

impl DerefMut for HostMeshShutdownGuard {
    fn deref_mut(&mut self) -> &mut HostMesh {
        &mut self.0
    }
}

impl Drop for HostMeshShutdownGuard {
    /// Best-effort cleanup for owned host meshes on drop.
    ///
    /// When a `HostMesh` is dropped, it attempts to shut down all
    /// hosts it owns:
    /// - If a Tokio runtime is available, we spawn an ephemeral
    ///   `Proc` + `Instance` and best-effort cast `ShutdownHost`
    ///   through the owned hosts. This ensures that the embedded
    ///   `BootstrapProcManager`s are dropped, and all child procs they
    ///   spawned are killed when the cast succeeds.
    /// - If no runtime is available, we cannot perform async cleanup
    ///   here; in that case we log a warning and rely on kernel-level
    ///   PDEATHSIG or the individual `BootstrapProcManager`'s `Drop`
    ///   as the final safeguard.
    ///
    /// This path is **last resort**: callers should prefer explicit
    /// [`HostMesh::shutdown`] to guarantee orderly teardown. Drop
    /// only provides opportunistic cleanup to prevent process leaks
    /// if shutdown is skipped.
    fn drop(&mut self) {
        if !self.0.shutdown_on_drop {
            tracing::debug!(
                name = "HostMeshStatus",
                host_mesh = %self.0.id,
                status = "DropCleanup::Skipped",
                "hostmesh drop-cleanup skipped after explicit stop/shutdown"
            );
            return;
        }

        tracing::info!(
            name = "HostMeshStatus",
            host_mesh = %self.0.id,
            status = "Dropping",
        );
        let current_ref = self.0.current_ref.clone();
        let host_count = current_ref.region().num_ranks();

        // Best-effort only when a Tokio runtime is available.
        if host_count == 0 {
            tracing::debug!(
                host_mesh = %self.0.id,
                "HostMesh drop cleanup skipped because no owned hosts remain"
            );
        } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let mesh_id = self.0.id.clone();
            let span = tracing::info_span!(
                "hostmesh_drop_cleanup",
                host_mesh = %mesh_id,
                hosts = host_count,
            );

            handle.spawn(
                async move {
                    // Spin up a tiny ephemeral proc+instance to get an
                    // Actor context.
                    match hyperactor::Proc::direct(
                        ChannelTransport::Unix.any(),
                        "hostmesh-drop".to_string(),
                    ) {
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                "failed to construct ephemeral Proc for drop-cleanup; \
                                 relying on PDEATHSIG/manager Drop"
                            );
                        }
                        Ok(proc) => {
                            let client = proc.client("drop");
                            if let Err(e) = current_ref.cast_shutdown(&client).await {
                                tracing::warn!(
                                    error = %e,
                                    "drop-cleanup: failed to cast ShutdownHost"
                                );
                            } else {
                                tracing::info!(
                                    hosts = host_count,
                                    "hostmesh drop-cleanup shutdown barrier complete"
                                );
                            }
                        }
                    }
                }
                .instrument(span),
            );
        } else {
            // No runtime here; PDEATHSIG and manager Drop remain the
            // last-resort safety net.
            tracing::warn!(
                host_mesh = %self.0.id,
                hosts = host_count,
                "HostMesh dropped without a Tokio runtime; skipping \
                 best-effort shutdown. This indicates that .shutdown() \
                 on this mesh has not been called before program exit \
                 (perhaps due to a missing call to \
                 'monarch.actor.shutdown_context()'?) This in turn can \
                 lead to backtrace output due to folly SIGTERM \
                 handlers."
            );
        }

        tracing::info!(
            name = "HostMeshStatus",
            host_mesh = %self.0.id,
            status = "Dropped",
        );
    }
}

/// Helper: legacy shim for error types that still require
/// RankedValues<Status>. TODO(shayne-fletcher): Delete this
/// shim once Error::ActorSpawnError carries a StatusMesh
/// (ValueMesh<Status>) directly. At that point, use the mesh
/// as-is and remove `mesh_to_rankedvalues_*` calls below.
/// is_sentinel should return true if the value matches a previous filled in
/// value. If the input value matches the sentinel, it gets replaced with the
/// default.
pub(crate) fn mesh_to_rankedvalues_with_default<T, F>(
    mesh: &ValueMesh<T>,
    default: T,
    is_sentinel: F,
    len: usize,
) -> RankedValues<T>
where
    T: Eq + Clone + 'static,
    F: Fn(&T) -> bool,
{
    let mut out = RankedValues::from((0..len, default));
    for (i, s) in mesh.values().enumerate() {
        if !is_sentinel(&s) {
            out.merge_from(RankedValues::from((i..i + 1, s)));
        }
    }
    out
}

/// A non-owning reference to a mesh of hosts.
///
/// Logically, this is a data structure that contains a set of ranked
/// hosts organized into a [`Region`]. `HostMeshRef`s can be sliced to
/// produce new references that contain a subset of the hosts in the
/// original mesh.
///
/// `HostMeshRef`s have a concrete syntax, implemented by its
/// `Display` and `FromStr` implementations.
///
/// This type does **not** control lifecycle. It only describes the
/// topology of hosts. To take ownership and perform deterministic
/// teardown, use [`HostMesh::take`], which returns an owned
/// [`HostMesh`] that guarantees cleanup on `shutdown()` or `Drop`.
///
/// Cloning this type does not confer ownership. If a corresponding
/// owned [`HostMesh`] shuts down the hosts, operations via a cloned
/// `HostMeshRef` may fail because the hosts are no longer running.
#[derive(Debug, Clone, Named, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct HostMeshRef {
    id: HostMeshId,
    host_agent_mesh: ActorMeshRef<HostAgent>,
    /// Uniform bootstrap command to use when spawning procs on this
    /// mesh. When `None`, each host agent uses its own default
    /// command. Per-proc overrides are supplied at spawn time via the
    /// `per_rank_bootstrap` parameter on [`HostMeshRef::spawn`].
    #[serde(default)]
    pub bootstrap_command: Option<BootstrapCommand>,
}

/// A function that produces a per-rank [`BootstrapCommand`], called
/// once per proc during spawn with that proc's [`view::Point`] over
/// the combined `host_extent ⊕ per_host` extent. Returning an error
/// aborts the spawn with that error surfaced as a configuration
/// failure.
pub type PerRankBootstrapFn = dyn Fn(view::Point) -> anyhow::Result<BootstrapCommand> + Send + Sync;

wirevalue::register_type!(HostMeshRef);

impl HostMeshRef {
    /// Create a new (raw) HostMeshRef from the provided region and associated
    /// ranks, which must match in cardinality.
    #[allow(clippy::result_large_err)]
    fn new(id: HostMeshId, region: Region, host_addrs: Vec<ProcAddr>) -> crate::Result<Self> {
        if region.num_ranks() != host_addrs.len() {
            return Err(crate::Error::InvalidRankCardinality {
                expected: region.num_ranks(),
                actual: host_addrs.len(),
            });
        }
        let host_agent_mesh = Self::host_agent_mesh_ref_from_addrs(&region, host_addrs)?;
        Ok(Self {
            id,
            host_agent_mesh,
            bootstrap_command: None,
        })
    }

    /// Create a new HostMeshRef from an arbitrary set of hosts. This is meant to
    /// enable extrinsic bootstrapping.
    pub fn from_hosts(id: HostMeshId, host_addrs: Vec<ProcAddr>) -> Self {
        let region = extent!(hosts = host_addrs.len()).into();
        let host_agent_mesh = Self::host_agent_mesh_ref_from_addrs(&region, host_addrs)
            .expect("host rank cardinality must match generated region");
        Self {
            id,
            host_agent_mesh,
            bootstrap_command: None,
        }
    }

    /// Create a new HostMeshRef from an arbitrary set of host mesh agents.
    pub fn from_host_agents(
        id: HostMeshId,
        agents: Vec<ActorRef<HostAgent>>,
    ) -> crate::Result<Self> {
        let region = extent!(hosts = agents.len()).into();
        let host_agent_mesh = Self::host_agent_mesh_ref_from_agents(&region, agents)?;
        Ok(Self {
            id,
            host_agent_mesh,
            bootstrap_command: None,
        })
    }

    /// Create a unit HostMeshRef that retains the host agent's complete location.
    pub fn from_host_agent(id: HostMeshId, agent: ActorRef<HostAgent>) -> crate::Result<Self> {
        Self::from_host_agents(id, vec![agent])
    }

    /// Return a new `HostMeshRef` that will use `cmd` when spawning procs,
    /// overriding the host agent's default bootstrap command.
    pub fn with_bootstrap(self, cmd: BootstrapCommand) -> Self {
        Self {
            bootstrap_command: Some(cmd),
            ..self
        }
    }

    fn host_agent_mesh_ref_from_addrs(
        region: &Region,
        host_addrs: Vec<ProcAddr>,
    ) -> crate::Result<ActorMeshRef<HostAgent>> {
        let agents = host_addrs.into_iter().map(host_agent_ref).collect();
        Self::host_agent_mesh_ref_from_agents(region, agents)
    }

    fn host_agent_mesh_ref_from_agents(
        region: &Region,
        agents: Vec<ActorRef<HostAgent>>,
    ) -> crate::Result<ActorMeshRef<HostAgent>> {
        let members = Arc::new(
            agents
                .into_iter()
                .map(|agent| agent.actor_addr().clone())
                .collect_mesh::<ValueMesh<_>>(region.clone())
                .map_err(|error| crate::Error::ConfigurationError(error.into()))?,
        );

        Ok(ActorMeshRef::new_managed(
            ActorMeshId::singleton(Label::strip(host_agent::HOST_MESH_AGENT_ACTOR_NAME)),
            // The host-agent mesh is not backed by a user proc mesh.
            None,
            region.clone(),
            None,
            members,
        ))
    }

    async fn cast_drain(
        &self,
        cx: &impl context::Actor,
        host_mesh_id: Option<HostMeshId>,
    ) -> anyhow::Result<()> {
        let region = self.region().clone();
        let num_hosts = region.num_ranks();
        if num_hosts == 0 {
            return Ok(());
        }

        // Each host reports a single-rank `Stopped` overlay once it has
        // drained; reduce them into a full StatusMesh so we can tell which
        // hosts (if any) never acknowledged.
        let (reply, rx) = cx.mailbox().open_idle_flush_accum_port(
            crate::StatusMesh::from_single(region.clone(), Status::NotExist),
            IdleFlushReducerOpts {
                idle_timeout: Duration::from_millis(50),
                abandon_timeout: Duration::from_secs(30),
                expected_updates_per_destination: NonZeroUsize::MIN,
            },
        );
        let mut reply = reply.bind();
        reply.return_undeliverable(false);

        let terminate_timeout =
            hyperactor_config::global::get(crate::bootstrap::MESH_TERMINATE_TIMEOUT);

        self.host_agent_mesh.cast(
            cx,
            host_agent::DrainHost {
                timeout: terminate_timeout,
                max_in_flight: hyperactor_config::global::get(
                    crate::bootstrap::MESH_TERMINATE_CONCURRENCY,
                )
                .clamp(1, 256),
                host_mesh_id,
                rank: Default::default(),
                reply,
            },
        )?;

        // Hosts only report after a (timeout-bounded) `terminate_children`, so
        // the barrier's max-idle must exceed the per-host drain timeout.
        let barrier_timeout = terminate_timeout.saturating_add(std::time::Duration::from_secs(30));

        match GetRankStatus::wait(rx, num_hosts, barrier_timeout, region).await {
            Ok(_) => Ok(()),
            Err(partial) => {
                let missing: Vec<usize> = partial
                    .values()
                    .enumerate()
                    .filter(|(_, status)| status.is_not_exist())
                    .map(|(rank, _)| rank)
                    .collect();
                anyhow::bail!(
                    "DrainHost barrier timed out after {:?}; {} of {} hosts did not acknowledge (host ranks {:?})",
                    barrier_timeout,
                    missing.len(),
                    num_hosts,
                    missing,
                )
            }
        }
    }

    async fn cast_shutdown(&self, cx: &impl context::Actor) -> anyhow::Result<()> {
        let num_hosts = self.region().num_ranks();
        if num_hosts == 0 {
            return Ok(());
        }

        // Each host replies its own rank directly once shutdown work is done.
        // `ShutdownHost` acks cannot be tree-reduced (hosts exit right after
        // acking), so we collect one direct reply per host on a plain
        // multi-receive port rather than a reduced barrier, and track which
        // ranks acknowledged so we can report the hosts that didn't.
        let (ack, mut rx) = cx.mailbox().open_port::<usize>();
        // Bind `.unsplit()`: every `PortRef` becomes a multipart part the cast
        // split loop would otherwise tree-reduce. `ShutdownHost` acks must reach
        // the caller directly (hosts exit right after acking), so mark this port
        // unsplit to keep it out of the reduction tree.
        let mut ack = ack.bind().unsplit();
        ack.return_undeliverable(false);

        let terminate_timeout =
            hyperactor_config::global::get(crate::bootstrap::MESH_TERMINATE_TIMEOUT);

        self.host_agent_mesh.cast(
            cx,
            host_agent::ShutdownHost {
                timeout: terminate_timeout,
                max_in_flight: hyperactor_config::global::get(
                    crate::bootstrap::MESH_TERMINATE_CONCURRENCY,
                )
                .clamp(1, 256),
                rank: Default::default(),
                ack,
            },
        )?;

        // Hosts only reply after a (timeout-bounded) termination pass, so the
        // per-reply wait must exceed the per-host terminate timeout.
        let barrier_timeout = terminate_timeout.saturating_add(std::time::Duration::from_secs(30));

        let mut acked = std::collections::HashSet::new();

        while acked.len() < num_hosts {
            match tokio::time::timeout(barrier_timeout, rx.recv()).await {
                Ok(Ok(rank)) => {
                    acked.insert(rank);
                }
                Ok(Err(err)) => return Err(anyhow::Error::from(err)),
                Err(_) => {
                    let missing: Vec<usize> =
                        (0..num_hosts).filter(|r| !acked.contains(r)).collect();

                    anyhow::bail!(
                        "ShutdownHost barrier timed out after {:?}; {} of {} hosts did not acknowledge shutdown (host ranks {:?})",
                        barrier_timeout,
                        missing.len(),
                        num_hosts,
                        missing,
                    );
                }
            }
        }
        Ok(())
    }

    /// Cast `StreamState<ProcState>` to every host agent so each host streams
    /// its procs' state back through the cast tree (fanning in at cast actor 0)
    /// instead of every host dialing the subscriber directly.
    pub(crate) fn cast_stream_state(
        &self,
        cx: &impl context::Actor,
        id: ResourceId,
        subscriber: hyperactor::PortRef<resource::RankedState<ProcState>>,
    ) -> anyhow::Result<()> {
        Ok(self.host_agent_mesh.cast(
            cx,
            resource::StreamState::<ProcState> {
                id,
                subscriber_rank: resource::Rank::default(),
                subscriber,
            },
        )?)
    }

    pub(crate) fn forward_wait_rank_status(
        &self,
        cx: &impl context::Actor,
        procs: impl IntoIterator<Item = ProcAddr>,
        region: Region,
        message: resource::WaitRankStatus,
    ) -> anyhow::Result<()> {
        for (view_rank, (create_rank, proc_id)) in region.slice().iter().zip(procs).enumerate() {
            let mut message = message.clone();
            message.id = ResourceId::new(proc_id.uid().clone(), proc_id.label().cloned());
            message.rank = resource::Rank::new(view_rank);
            self.host_agent_for_proc_rank(&region, create_rank)
                .post(cx, message);
        }
        Ok(())
    }

    /// Returns the host entries as `(addr_string, ActorRef<HostAgent>)` pairs.
    /// Used by `MeshAdminAgent::effective_hosts()` to merge C into the
    /// admin's host list (see CH-1 in mesh_admin module doc).
    pub(crate) fn host_entries(&self) -> Vec<(String, ActorRef<HostAgent>)> {
        self.host_agent_mesh
            .values()
            .map(|agent| (agent.actor_addr().addr().to_string(), agent.clone()))
            .collect()
    }

    /// Push client config to all host agents in this mesh via the HostAgent
    /// actor mesh.
    ///
    /// Each host installs the attrs as `Source::ClientOverride`.
    /// Idempotent: sending the same attrs twice replaces the layer.
    ///
    /// Implements HM-1, HM-2, HM-3, and HM-4 (see module docs): returns
    /// `Err(ConfigPushError)` if the acknowledgement barrier does not complete.
    /// Each host acks its own ordinal via a reduced status barrier, so a
    /// timeout names exactly the hosts that did not install. Only a synchronous
    /// failure to initiate the cast at all is reported mesh-wide.
    pub(crate) async fn push_config(
        &self,
        cx: &impl context::Actor,
        attrs: hyperactor_config::attrs::Attrs,
    ) -> Result<(), ConfigPushError> {
        let timeout = hyperactor_config::global::get(crate::config::MESH_ATTACH_CONFIG_TIMEOUT);
        // Each host's channel address, which the message prints, and its
        // service proc's full address, which keeps any `Via` route (HM-4).
        let hosts: Vec<(ChannelAddr, ProcAddr)> = self
            .host_agent_mesh
            .values()
            .map(|agent| {
                (
                    agent.actor_addr().addr().clone(),
                    agent.actor_addr().proc_addr(),
                )
            })
            .collect();
        let num_hosts = hosts.len();

        if num_hosts == 0 {
            tracing::info!(success = 0, "push_config complete");
            return Ok(());
        }

        fn failures_for_hosts(
            hosts: &[(ChannelAddr, ProcAddr)],
            mut make_failure: impl FnMut() -> ConfigPushFailure,
        ) -> ConfigPushError {
            ConfigPushError {
                failures: hosts
                    .iter()
                    .cloned()
                    .map(|(host_addr, proc_addr)| (host_addr, proc_addr, make_failure()))
                    .collect(),
            }
        }

        let region = self.region().clone();

        // Each host posts a single-rank `Running` overlay at its ordinal once
        // it has installed the config; reduce them into a StatusMesh barrier so
        // a timeout names exactly which hosts (if any) never acknowledged.
        let (reply, rx) = cx.mailbox().open_idle_flush_accum_port(
            crate::StatusMesh::from_single(region.clone(), Status::NotExist),
            IdleFlushReducerOpts {
                idle_timeout: Duration::from_millis(50),
                abandon_timeout: Duration::from_secs(30),
                expected_updates_per_destination: NonZeroUsize::MIN,
            },
        );
        let mut reply = reply.bind();
        reply.return_undeliverable(false);

        // HM-3: an unreachable host does not bounce the outbound request into
        // the caller's `Undeliverable<MessageEnvelope>` handler — it surfaces as
        // a channel-level `BrokenLink` (logged at debug), and the missing ack is
        // detected by the barrier timeout below. `return_undeliverable(false)`
        // above covers the ack direction. Covered by
        // `test_attach_fails_closed_on_unreachable_host`.
        if let Err(err) = self.host_agent_mesh.cast(
            cx,
            host_agent::SetClientConfig {
                attrs,
                rank: Default::default(),
                reply,
            },
        ) {
            let error = err.to_string();

            tracing::warn!(error = %error, "config push cast failed");

            // The collective cast could not be initiated at all (a synchronous
            // send failure, before any host was contacted) — genuinely
            // mesh-wide, so report every host.
            return Err(failures_for_hosts(&hosts, || {
                ConfigPushFailure::CastFailed(error.clone())
            }));
        }

        match GetRankStatus::wait(rx, num_hosts, timeout, region).await {
            Ok(_) => {
                tracing::info!(success = num_hosts, "push_config complete");
                Ok(())
            }
            Err(partial) => {
                // Ranks still at `NotExist` never acknowledged within the
                // timeout (or the reply channel closed). Report exactly those
                // hosts, preserving per-host identity (HM-4).
                let failures = unacknowledged_hosts(
                    &hosts,
                    partial.values().map(|status| status.is_not_exist()),
                );

                tracing::info!(
                    success = num_hosts - failures.len(),
                    failed = failures.len(),
                    "push_config complete with failures"
                );

                Err(ConfigPushError { failures })
            }
        }
    }

    /// Spawn a ProcMesh onto this host mesh. The per_host extent specifies the shape
    /// of the procs to spawn on each host.
    ///
    /// `proc_bind`, when provided, is a per-process CPU/NUMA binding
    /// configuration. Its length must equal the number of ranks in
    /// `per_host`. Each entry maps binding keys (`cpunodebind`,
    /// `membind`, `physcpubind`, `cpus`) to their values.
    /// Only takes effect when running on Linux.
    ///
    /// `per_rank_bootstrap`, when provided, is a function called once
    /// per proc to produce that proc's [`BootstrapCommand`]. The
    /// function receives a [`view::Point`] over the combined
    /// `host_extent ⊕ per_host` extent. Its return value takes
    /// precedence over `self.bootstrap_command` for that proc only.
    ///
    /// Spawn is issued as a single `SpawnProcs` cast — each HostAgent spawns all
    /// of its per-host proc slots — then fenced with an accumulated status
    /// barrier so returned procs are addressable and ready.
    #[allow(clippy::result_large_err)]
    pub async fn spawn<C: context::Actor>(
        &self,
        cx: &C,
        name: &str,
        per_host: Extent,
        proc_bind: Option<Vec<ProcBind>>,
        per_rank_bootstrap: Option<Box<PerRankBootstrapFn>>,
    ) -> crate::Result<ProcMesh>
    where
        C::A: Handler<MeshFailure>,
    {
        self.spawn_inner(
            cx,
            ProcMeshId::instance(Label::strip(name)),
            per_host,
            proc_bind,
            per_rank_bootstrap,
        )
        .await
    }

    #[hyperactor::instrument(fields(host_mesh=self.id.to_string(), proc_mesh=proc_mesh_id.to_string()))]
    async fn spawn_inner<C: context::Actor>(
        &self,
        cx: &C,
        proc_mesh_id: ProcMeshId,
        per_host: Extent,
        proc_bind: Option<Vec<ProcBind>>,
        per_rank_bootstrap: Option<Box<PerRankBootstrapFn>>,
    ) -> crate::Result<ProcMesh>
    where
        C::A: Handler<MeshFailure>,
    {
        tracing::info!(name = "HostMeshStatus", status = "ProcMesh::Spawn::Attempt");
        tracing::info!(name = "ProcMeshStatus", status = "Spawn::Attempt",);
        let result = self
            .spawn_inner_inner(cx, proc_mesh_id, per_host, proc_bind, per_rank_bootstrap)
            .await;
        match &result {
            Ok(_) => {
                tracing::info!(name = "HostMeshStatus", status = "ProcMesh::Spawn::Success");
                tracing::info!(name = "ProcMeshStatus", status = "Spawn::Success");
            }
            Err(error) => {
                tracing::error!(name = "HostMeshStatus", status = "ProcMesh::Spawn::Failed", %error);
                tracing::error!(name = "ProcMeshStatus", status = "Spawn::Failed", %error);
            }
        }
        result
    }

    async fn spawn_inner_inner<C: context::Actor>(
        &self,
        cx: &C,
        proc_mesh_id: ProcMeshId,
        per_host: Extent,
        proc_bind: Option<Vec<ProcBind>>,
        per_rank_bootstrap: Option<Box<PerRankBootstrapFn>>,
    ) -> crate::Result<ProcMesh>
    where
        C::A: Handler<MeshFailure>,
    {
        let per_host_labels = per_host.labels().iter().collect::<HashSet<_>>();
        let host_labels = self.region().labels().iter().collect::<HashSet<_>>();
        if !per_host_labels
            .intersection(&host_labels)
            .collect::<Vec<_>>()
            .is_empty()
        {
            return Err(crate::Error::ConfigurationError(anyhow::anyhow!(
                "per_host dims overlap with existing dims when spawning proc mesh"
            )));
        }
        if let Some(proc_bind) = proc_bind.as_ref()
            && proc_bind.len() != per_host.num_ranks()
        {
            return Err(crate::Error::ConfigurationError(anyhow::anyhow!(
                "proc_bind length does not match per_host extent"
            )));
        }

        let extent = self
            .region()
            .extent()
            .concat(&per_host)
            .map_err(|err| crate::Error::ConfigurationError(err.into()))?;

        let region: Region = extent.clone().into();

        tracing::info!(
            name = "ProcMeshStatus",
            status = "Spawn::Attempt",
            %region,
            "spawning proc mesh"
        );

        let mut procs = Vec::new();
        let num_ranks = region.num_ranks();
        let expected_updates_per_destination = NonZeroUsize::new(per_host.num_ranks())
            .expect("a per-host region contains at least one rank");
        // Accumulator outputs full StatusMesh snapshots; seed with
        // NotExist.
        let (port, rx) = cx.mailbox().open_idle_flush_accum_port(
            crate::StatusMesh::from_single(region.clone(), Status::NotExist),
            IdleFlushReducerOpts {
                idle_timeout: Duration::from_millis(50),
                abandon_timeout: Duration::from_secs(30),
                expected_updates_per_destination,
            },
        );

        // Build each proc's `ProcRef` up front from the same slot derivation used
        // by the HostAgent spawn and wait handlers.
        let mut proc_names = Vec::new();
        let client_config_override = hyperactor_config::global::propagatable_attrs();
        for (host_rank, agent) in self.host_agent_mesh.values().enumerate() {
            for (_, create_rank, proc_name) in
                host_agent::proc_slots(&proc_mesh_id, host_rank, per_host.num_ranks())
            {
                proc_names.push(proc_name.clone());
                let proc_id = named_proc_on_host(&agent, &proc_name);
                let proc_agent =
                    ActorRef::attest(proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME));
                tracing::info!(
                    name = "ProcMeshStatus",
                    status = "Spawn::CreatingProc",
                    %proc_id,
                    rank = create_rank,
                );
                procs.push(crate::proc_mesh::ProcRef::new(
                    proc_id,
                    create_rank,
                    // TODO: specify or retrieve from state instead, to avoid attestation.
                    proc_agent,
                ));
            }
        }

        let mut reply_port = port.bind();

        reply_port.return_undeliverable(false);

        let total_procs = self.region().num_ranks() * per_host.num_ranks();

        let bootstrap_commands = match per_rank_bootstrap.as_ref() {
            Some(per_rank_bootstrap) => Some(
                (0..total_procs)
                    .map(|create_rank| {
                        per_rank_bootstrap(
                            extent
                                .point_of_rank(create_rank)
                                .expect("rank in combined extent"),
                        )
                        .map(Some)
                        .map_err(crate::Error::ConfigurationError)
                    })
                    .collect::<crate::Result<Vec<_>>>()?,
            ),
            None => None,
        };

        // Start each host's proc slots, then subscribe to their readiness on the
        // same ordered sender-destination streams.
        self.host_agent_mesh.cast(
            cx,
            host_agent::SpawnProcs {
                rank: resource::Rank::default(),
                proc_mesh_id: proc_mesh_id.clone(),
                num_per_host: per_host.num_ranks(),
                client_config_override,
                host_mesh_id: Some(self.id.clone()),
                default_bootstrap_command: self.bootstrap_command.clone(),
                proc_bind,
                bootstrap_commands,
            },
        )?;
        self.host_agent_mesh.cast(
            cx,
            host_agent::WaitProcs {
                rank: resource::Rank::default(),
                proc_mesh_id: proc_mesh_id.clone(),
                num_per_host: per_host.num_ranks(),
                status_reply: reply_port,
            },
        )?;

        let start_time = tokio::time::Instant::now();

        // Wait on accumulated StatusMesh snapshots until complete or
        // timeout.
        match GetRankStatus::wait(
            rx,
            num_ranks,
            hyperactor_config::global::get(PROC_SPAWN_MAX_IDLE),
            region.clone(), // fallback mesh if nothing arrives
        )
        .await
        {
            Ok(statuses) => {
                // If any rank is terminating, surface a
                // ProcCreationError pointing at that rank.
                if let Some((rank, status)) = statuses
                    .values()
                    .enumerate()
                    .find(|(_, s)| s.is_terminating())
                {
                    let proc_name = &proc_names[rank];
                    let host_rank = rank / per_host.num_ranks();
                    let mesh_agent = self
                        .host_agent_mesh
                        .get(host_rank)
                        .expect("host rank must be in host agent mesh")
                        .clone();
                    let (reply_tx, mut reply_rx) = cx.mailbox().open_port();
                    let mut reply_tx = reply_tx.bind();
                    // If this proc dies or some other issue renders the reply undeliverable,
                    // the reply does not need to be returned to the sender.
                    reply_tx.return_undeliverable(false);
                    mesh_agent.post(
                        cx,
                        resource::GetState {
                            id: proc_name.clone(),
                            reply: reply_tx,
                        },
                    );
                    let state = match tokio::time::timeout(
                        hyperactor_config::global::get(PROC_SPAWN_MAX_IDLE),
                        reply_rx.recv(),
                    )
                    .await
                    {
                        Ok(Ok(state)) => state,
                        _ => resource::State {
                            id: proc_name.clone(),
                            status,
                            state: None,
                            generation: 0,
                            timestamp: std::time::SystemTime::now(),
                        },
                    };

                    tracing::error!(
                        name = "ProcMeshStatus",
                        status = "Spawn::GetRankStatus",
                        rank = host_rank,
                        "rank {} is terminating with state: {}",
                        host_rank,
                        state
                    );

                    return Err(crate::Error::ProcCreationError {
                        state: Box::new(state),
                        host_rank,
                        mesh_agent,
                    });
                }
            }
            Err(complete) => {
                tracing::error!(
                    name = "ProcMeshStatus",
                    status = "Spawn::GetRankStatus",
                    "timeout after {:?} when waiting for procs being created",
                    hyperactor_config::global::get(PROC_SPAWN_MAX_IDLE),
                );
                // Fill remaining ranks with a timeout status via the
                // legacy shim.
                let legacy = mesh_to_rankedvalues_with_default(
                    &complete,
                    Status::Timeout(start_time.elapsed()),
                    Status::is_not_exist,
                    num_ranks,
                );
                return Err(crate::Error::ProcSpawnError { statuses: legacy });
            }
        }

        let mut mesh = ProcMesh::create(proc_mesh_id, extent, self.clone(), procs);
        if let Ok(ref mut mesh) = mesh {
            // Spawn a unique mesh controller for each proc mesh, so the type of the
            // mesh can be preserved. Procs reached a non-terminating state above,
            // so seed the controller's per-rank statuses as Running.
            let mesh_ref: ProcMeshRef = (**mesh).clone();
            let region = ndslice::view::Ranked::region(&mesh_ref).clone();
            let initial_statuses: crate::ValueMesh<resource::Status> =
                std::iter::repeat_n(resource::Status::Running, region.num_ranks())
                    .collect_mesh::<crate::ValueMesh<_>>(region)?;
            let controller = ProcMeshController::new(mesh_ref, None, None, initial_statuses);
            // hyperactor::proc AI-3: controller name must include mesh
            // identity for proc-wide ActorAddr uniqueness.
            let controller_name = format!("{}_{}", PROC_MESH_CONTROLLER_NAME, mesh.id());
            let controller_handle = cx.spawn_with_label(&controller_name, controller);
            // Bind the actor's well-known ports (Signal, IntrospectMessage,
            // Undeliverable). Without this, the controller's mailbox has no
            // port entries and messages (including introspection queries)
            // are returned as undeliverable.
            let controller_ref: ActorRef<ProcMeshController> = controller_handle.bind();
            mesh.set_controller(Some(controller_ref));
        }
        mesh
    }

    /// The identity of the referenced host mesh.
    pub fn id(&self) -> &HostMeshId {
        &self.id
    }

    /// The `ActorMesh<HostAgent>` backing this host mesh. Casting to it routes
    /// through the host mesh's cast tree (root = its cast actor 0), so replies
    /// to a bound port reduce up the tree instead of every host dialing the
    /// caller directly.
    pub(crate) fn agent_mesh(&self) -> &ActorMeshRef<HostAgent> {
        &self.host_agent_mesh
    }

    /// The host channel addresses in rank order.
    pub fn host_addrs(&self) -> Vec<ChannelAddr> {
        self.host_agent_mesh
            .values()
            .map(|agent| agent.actor_addr().addr().clone())
            .collect()
    }

    fn host_agent_for_proc_rank(
        &self,
        proc_region: &Region,
        create_rank: usize,
    ) -> &ActorRef<HostAgent> {
        let host_dims = self.region().labels().len();
        assert!(
            proc_region.labels().starts_with(self.region().labels()),
            "proc mesh host dimensions must match its originating host mesh"
        );

        let host_rank = if host_dims == 0 {
            0
        } else {
            // Proc meshes concatenate the host dimensions with the per-host
            // dimensions. The last host dimension's stride is therefore the
            // number of proc slots assigned to each host.
            let procs_per_host = proc_region.slice().strides()[host_dims - 1];
            create_rank / procs_per_host
        };
        self.get(host_rank)
            .expect("proc rank must map to a host in its originating host mesh")
    }

    /// Pair each proc in a proc mesh with its resource id and owning host
    /// agent, in view-rank order. `region` must be the proc mesh's
    /// creation-time region because its ranks determine which host owns
    /// each proc.
    fn proc_stop_targets<'a>(
        &'a self,
        procs: impl IntoIterator<Item = ProcAddr>,
        region: &'a Region,
    ) -> impl Iterator<Item = (ResourceId, &'a ActorRef<HostAgent>)> + 'a {
        let procs = procs.into_iter().collect::<Vec<_>>();
        assert_eq!(
            procs.len(),
            region.num_ranks(),
            "proc addresses must match the proc mesh region"
        );
        region
            .slice()
            .iter()
            .zip(procs)
            .map(move |(create_rank, proc_id)| {
                (
                    ResourceId::new(proc_id.uid().clone(), proc_id.label().cloned()),
                    self.host_agent_for_proc_rank(region, create_rank),
                )
            })
    }

    /// Post `Stop` for every proc in a proc mesh without waiting for the
    /// procs to terminate. Use [`HostMeshRef::wait_proc_mesh_stopped`] to
    /// wait for termination.
    pub(crate) fn send_stop_proc_mesh(
        &self,
        cx: &impl hyperactor::context::Actor,
        procs: impl IntoIterator<Item = ProcAddr>,
        region: &Region,
        reason: String,
    ) {
        let proc_names = self
            .proc_stop_targets(procs, region)
            .map(|(proc_resource_id, host_agent)| {
                host_agent.post(
                    cx,
                    resource::Stop {
                        id: proc_resource_id.clone(),
                        reason: reason.clone(),
                    },
                );
                proc_resource_id.to_string()
            })
            .collect::<Vec<_>>();
        tracing::info!(
            name = "HostMeshStatus",
            status = "ProcMesh::Stop::Sent",
            "sending Stop to proc mesh for {} procs: {}",
            proc_names.len(),
            proc_names.join(", ")
        );
    }

    /// Wait for every proc in a proc mesh to terminate after
    /// [`HostMeshRef::send_stop_proc_mesh`].
    ///
    /// On success returns the final per-rank `StatusMesh`, in which every
    /// rank is guaranteed to be `is_terminated()` (`Stopped`, `Failed`, or
    /// `Timeout`). Callers can apply these statuses to controller health
    /// state so that subsequent `GetState` queries reflect reality.
    ///
    /// Returns `crate::Error::ProcMeshStopError` if any rank did not reach
    /// a terminal state within `PROC_STOP_MAX_IDLE`; the error carries the
    /// best-known per-rank statuses for the same purpose.
    /// `region` must be the proc mesh's creation-time region because its ranks
    /// determine which host owns each proc.
    #[hyperactor::instrument(fields(host_mesh=self.id.to_string(), proc_mesh=proc_mesh_id.to_string()))]
    pub(crate) async fn wait_proc_mesh_stopped(
        &self,
        cx: &impl hyperactor::context::Actor,
        proc_mesh_id: &ProcMeshId,
        procs: impl IntoIterator<Item = ProcAddr>,
        region: Region,
    ) -> crate::Result<crate::StatusMesh> {
        let num_ranks = region.num_ranks();
        let (port, rx) = cx.mailbox().open_idle_flush_accum_port(
            crate::StatusMesh::from_single(region.clone(), Status::NotExist),
            IdleFlushReducerOpts {
                idle_timeout: Duration::from_millis(50),
                abandon_timeout: Duration::from_secs(30),
                expected_updates_per_destination: NonZeroUsize::MIN,
            },
        );
        let mut reply = port.bind();
        reply.return_undeliverable(false);
        for (view_rank, (proc_resource_id, host_agent)) in
            self.proc_stop_targets(procs, &region).enumerate()
        {
            host_agent
                .wait_rank_status(
                    cx,
                    proc_resource_id,
                    resource::Rank::new(view_rank),
                    Status::Stopped,
                    reply.clone(),
                )
                .await
                .map_err(|error| crate::Error::CallError(host_agent.actor_addr().clone(), error))?;
        }

        let start_time = tokio::time::Instant::now();

        match GetRankStatus::wait(
            rx,
            num_ranks,
            hyperactor_config::global::get(PROC_STOP_MAX_IDLE),
            region.clone(), // fallback mesh if nothing arrives
        )
        .await
        {
            Ok(statuses) => {
                let all_stopped = statuses.values().all(|s| s.is_terminated());
                if !all_stopped {
                    let legacy = mesh_to_rankedvalues_with_default(
                        &statuses,
                        Status::NotExist,
                        Status::is_not_exist,
                        num_ranks,
                    );
                    tracing::error!(
                        name = "ProcMeshStatus",
                        status = "FailedToStop",
                        "failed to terminate proc mesh: {:?}",
                        statuses,
                    );
                    return Err(crate::Error::ProcMeshStopError { statuses: legacy });
                }
                tracing::info!(name = "ProcMeshStatus", status = "Stopped");
                Ok(statuses)
            }
            Err(complete) => {
                // Fill remaining ranks with a timeout status via the
                // legacy shim.
                let legacy = mesh_to_rankedvalues_with_default(
                    &complete,
                    Status::Timeout(start_time.elapsed()),
                    Status::is_not_exist,
                    num_ranks,
                );
                tracing::error!(
                    name = "ProcMeshStatus",
                    status = "StoppingTimeout",
                    "failed to terminate proc mesh {} before timeout: {:?}",
                    proc_mesh_id,
                    legacy,
                );
                Err(crate::Error::ProcMeshStopError { statuses: legacy })
            }
        }
    }
}

/// An ordered set of host entries, deduplicated by host-agent identity in
/// first-seen order.
///
/// Insertion is idempotent by construction — SA-3 (dedup by identity)
/// is a property of this type, not a comment on careful control flow.
/// First-seen order is preserved: the first occurrence of a given
/// identity wins; subsequent duplicates are silently dropped.
struct HostSet {
    seen: HashSet<ActorId>,
    entries: Vec<(String, ActorRef<HostAgent>)>,
}

impl HostSet {
    fn new() -> Self {
        Self {
            seen: HashSet::new(),
            entries: Vec::new(),
        }
    }

    /// Insert a host entry. No-op if its identity is already present (SA-3).
    /// First-seen order is preserved.
    fn insert(&mut self, addr: String, agent_ref: ActorRef<HostAgent>) {
        if self.seen.insert(agent_ref.actor_addr().id().clone()) {
            self.entries.push((addr, agent_ref));
        }
    }

    /// Extend from a `HostMeshRef`. SA-3 applies per entry.
    fn extend_from_mesh(&mut self, mesh: &HostMeshRef) {
        for (addr, agent) in mesh.host_entries() {
            self.insert(addr, agent);
        }
    }

    fn into_vec(self) -> Vec<(String, ActorRef<HostAgent>)> {
        self.entries
    }
}

/// Ordered union of hosts from meshes and optional client host entries,
/// deduplicated by host-agent identity in first-seen order.
///
/// SA-3 dedup and SA-6 client-host merge are structural properties
/// of [`HostSet`], not invariants on this function's control flow.
fn aggregate_hosts(
    meshes: &[impl AsRef<HostMeshRef>],
    client_host_entries: Option<Vec<(String, ActorRef<HostAgent>)>>,
) -> Vec<(String, ActorRef<HostAgent>)> {
    let mut set = HostSet::new();

    // SA-3: dedup across all mesh hosts in first-seen order.
    for mesh in meshes {
        set.extend_from_mesh(mesh.as_ref());
    }

    // CH-1 / SA-6: client host entries merged after mesh aggregation.
    if let Some(entries) = client_host_entries {
        for (addr, agent_ref) in entries {
            set.insert(addr, agent_ref);
        }
    }

    set.into_vec()
}

/// Spawn a [`MeshAdminAgent`] that aggregates hosts from multiple
/// meshes.
///
/// The admin agent runs on the caller's local proc — the `Proc` of
/// the actor context `cx`. Hosts are deduplicated by actor ID across
/// all meshes.
///
/// Spawn a `MeshAdminAgent` aggregating topology across one or more
/// meshes. Binds `admin_addr` (default: `MESH_ADMIN_ADDR` config)
/// before spawning, so a bind failure returns an error and spawns
/// nothing. Then waits for the agent to finish `init`. An `init`
/// failure still goes through normal actor supervision; if the caller
/// survives it, this returns an error instead of waiting forever.
/// Returns a typed `ActorRef<MeshAdminAgent>`. Callers that need the
/// admin URL query it via `get_admin_addr`.
///
/// See the `mesh_admin` module doc for the SA-* (spawn/aggregation),
/// CH-* (client host), and AI-* (admin identity) invariants.
pub async fn spawn_admin(
    meshes: impl IntoIterator<Item = impl AsRef<HostMeshRef>>,
    cx: &impl hyperactor::context::Actor,
    admin_addr: Option<std::net::SocketAddr>,
    telemetry_url: Option<String>,
) -> anyhow::Result<ActorRef<MeshAdminAgent>> {
    let meshes: Vec<_> = meshes.into_iter().collect();
    anyhow::ensure!(!meshes.is_empty(), "at least one mesh is required (SA-1)");
    for (i, mesh) in meshes.iter().enumerate() {
        anyhow::ensure!(
            mesh.as_ref().region().num_ranks() != 0,
            "mesh at index {} has no hosts (SA-2)",
            i,
        );
    }

    let client_entries =
        crate::global_context::try_this_host().map(|client_host| client_host.host_entries());
    let hosts = aggregate_hosts(&meshes, client_entries);

    let root_client_id = cx.mailbox().actor_addr().clone();

    let bind_addr = match admin_addr {
        Some(addr) => addr,
        None => hyperactor_config::global::get_cloned(crate::config::MESH_ADMIN_ADDR)
            .parse_socket_addr()
            .map_err(|e| anyhow::anyhow!("invalid MESH_ADMIN_ADDR config: {}", e))?,
    };
    // A bind failure must not spawn the singleton admin actor: its id
    // would stay reserved and block a retry.
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .and_then(|listener| listener.into_std())
        .map_err(|e| {
            anyhow::anyhow!(
                "mesh admin: cannot bind {bind_addr}: {e}; stop the process using it \
                 or choose another address with HYPERACTOR_MESH_ADMIN_ADDR"
            )
        })?;

    // Spawn the admin on the caller's local proc. Placement now
    // follows the caller context rather than mesh topology.
    let local_proc = cx.instance().proc();
    let agent_handle = local_proc.spawn_bound_with_uid(
        Uid::singleton(Label::new(crate::mesh_admin::MESH_ADMIN_ACTOR_NAME).unwrap()),
        crate::mesh_admin::MeshAdminAgent::new(
            hosts,
            Some(root_client_id),
            listener,
            telemetry_url,
        ),
    )?;
    let initialized = agent_handle
        .status()
        .wait_for(|status| {
            matches!(status, ActorStatus::Idle | ActorStatus::Processing(..))
                || status.is_terminal()
        })
        .await
        .expect("the actor handle keeps the status channel open")
        .clone();
    match initialized {
        ActorStatus::Failed(error) => anyhow::bail!("mesh admin: init failed: {error}"),
        ActorStatus::Stopped(reason) => anyhow::bail!("mesh admin: stopped during init: {reason}"),
        _ => {}
    }
    let admin_ref = agent_handle.bind();
    Ok(admin_ref)
}

/// Add the hosts of `meshes` to a running admin's topology, such as
/// the host of a client that connects after the admin started.
/// `owner_pid` is the process on the admin's machine that runs these
/// hosts; the admin drops them once they stop answering and that
/// process has exited.
pub async fn add_admin_hosts(
    admin: &ActorRef<MeshAdminAgent>,
    meshes: impl IntoIterator<Item = impl AsRef<HostMeshRef>>,
    owner_pid: u32,
    cx: &impl hyperactor::context::Actor,
) -> anyhow::Result<()> {
    let meshes: Vec<_> = meshes.into_iter().collect();
    let hosts = aggregate_hosts(&meshes, None)
        .into_iter()
        .map(|(_, host)| host)
        .collect();
    admin.add_hosts(cx, hosts, owner_pid).await
}

impl view::Ranked for HostMeshRef {
    type Item = ActorRef<HostAgent>;

    fn region(&self) -> &Region {
        self.host_agent_mesh.region()
    }

    fn get(&self, rank: usize) -> Option<&Self::Item> {
        self.host_agent_mesh.get(rank)
    }
}

impl view::RankedSliceable for HostMeshRef {
    fn sliced(&self, region: Region) -> Self {
        Self {
            id: self.id.clone(),
            host_agent_mesh: self.host_agent_mesh.sliced(region),
            bootstrap_command: self.bootstrap_command.clone(),
        }
    }
}

impl std::fmt::Display for HostMeshRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:", self.id)?;
        for (rank, agent) in self.host_agent_mesh.values().enumerate() {
            if rank > 0 {
                write!(f, ",")?;
            }
            let proc_addr = agent.actor_addr().proc_addr();
            write!(f, "{}", proc_addr)?;
        }
        write!(f, "@{}", self.region())
    }
}

/// The type of error occuring during `HostMeshRef` parsing.
#[derive(thiserror::Error, Debug)]
pub enum HostMeshRefParseError {
    #[error(transparent)]
    RegionParseError(#[from] RegionParseError),

    #[error("invalid host mesh ref: missing region")]
    MissingRegion,

    #[error("invalid host mesh ref: missing id")]
    MissingId,

    #[error(transparent)]
    InvalidId(#[from] crate::mesh_id::ResourceIdParseError),

    #[error(transparent)]
    InvalidHostMeshRef(#[from] Box<crate::Error>),

    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl From<crate::Error> for HostMeshRefParseError {
    fn from(err: crate::Error) -> Self {
        Self::InvalidHostMeshRef(Box::new(err))
    }
}

fn parse_host_agent_ref(host_ref: &str) -> anyhow::Result<ActorRef<HostAgent>> {
    Ok(host_agent_ref(ProcAddr::from_str(host_ref)?))
}

impl FromStr for HostMeshRef {
    type Err = HostMeshRefParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (id_str, rest) = s.split_once(':').ok_or(HostMeshRefParseError::MissingId)?;

        let id = HostMeshId::from_str(id_str)?;

        let (host_refs, region) = rest
            .rsplit_once('@')
            .ok_or(HostMeshRefParseError::MissingRegion)?;
        let host_agents = if host_refs.trim().is_empty() {
            Vec::new()
        } else {
            host_refs
                .split(',')
                .map(str::trim)
                .map(parse_host_agent_ref)
                .collect::<anyhow::Result<Vec<_>>>()?
        };
        let region = region.parse()?;
        let host_agent_mesh = Self::host_agent_mesh_ref_from_agents(&region, host_agents)?;
        Ok(Self {
            id,
            host_agent_mesh,
            bootstrap_command: None,
        })
    }
}

#[cfg(test)]
mod tests {
    #[cfg(fbcode_build)]
    use std::assert_matches;

    use hyperactor::ActorAddr;
    use hyperactor::Proc;
    use hyperactor::ProcId;
    use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;
    #[cfg(fbcode_build)]
    use hyperactor_config::attrs::Attrs;
    use ndslice::ViewExt;
    use ndslice::extent;
    #[cfg(fbcode_build)]
    use timed_test::assert_no_process_leak;
    #[cfg(fbcode_build)]
    use tokio::process::Command;
    #[cfg(fbcode_build)]
    use tracing_test::traced_test;

    use super::*;
    #[cfg(fbcode_build)]
    use crate::ActorMesh;
    #[cfg(fbcode_build)]
    use crate::Bootstrap;
    #[cfg(fbcode_build)]
    use crate::bootstrap::MESH_TAIL_LOG_LINES;
    #[cfg(fbcode_build)]
    use crate::resource::Status;
    #[cfg(fbcode_build)]
    use crate::testactor;
    #[cfg(fbcode_build)]
    use crate::testactor::GetConfigAttrs;
    #[cfg(fbcode_build)]
    use crate::testactor::SetConfigAttrs;
    use crate::testing;

    #[test]
    fn test_host_mesh_subset() {
        let hosts: HostMeshRef = "test:service<2>@inproc://1,service<3>@inproc://2,service<4>@inproc://3,service<5>@inproc://4@replica=2/2,host=2/1"
            .parse()
            .unwrap();
        assert_eq!(
            hosts.range("replica", 1).unwrap().to_string(),
            "test:service<4>@inproc://3,service<5>@inproc://4@2+replica=1/2,host=2/1"
        );
    }

    #[test]
    fn test_host_mesh_ref_parse_roundtrip() {
        let host_mesh_ref = HostMeshRef::new(
            HostMeshId::singleton(Label::new("test").unwrap()),
            extent!(replica = 2, host = 2).into(),
            vec![
                ProcAddr::instance("tcp:127.0.0.1:123".parse().unwrap(), SERVICE_PROC_NAME),
                ProcAddr::instance("tcp:127.0.0.1:123".parse().unwrap(), SERVICE_PROC_NAME),
                ProcAddr::instance("tcp:127.0.0.1:123".parse().unwrap(), SERVICE_PROC_NAME),
                ProcAddr::instance("tcp:127.0.0.1:123".parse().unwrap(), SERVICE_PROC_NAME),
            ],
        )
        .unwrap();

        let parsed: HostMeshRef = host_mesh_ref.to_string().parse().unwrap();
        assert_eq!(parsed.id().to_string(), host_mesh_ref.id().to_string());
        assert_eq!(parsed.region(), host_mesh_ref.region());
        assert_eq!(parsed.host_addrs(), host_mesh_ref.host_addrs());
        assert_eq!(parsed.bootstrap_command, host_mesh_ref.bootstrap_command);
    }

    /// Allocate a new port on localhost. This drops the listener, releasing the socket,
    /// before returning. Hyperactor's channel::net applies SO_REUSEADDR, so we do not hav
    /// to wait out the socket's TIMED_WAIT state.
    ///
    /// Even so, this is racy.
    fn free_localhost_addr() -> ChannelAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        ChannelAddr::Tcp(listener.local_addr().unwrap())
    }

    #[cfg(fbcode_build)]
    async fn execute_extrinsic_allocation(config: &hyperactor_config::global::ConfigLock) {
        let _guard = config.override_key(crate::bootstrap::MESH_BOOTSTRAP_ENABLE_PDEATHSIG, false);

        let program = crate::testresource::get("monarch/hyperactor_mesh/bootstrap");

        let hosts = vec![
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
        ];

        let mut children = Vec::new();
        let mut ready = Vec::new();
        for host in hosts.iter() {
            let callback = HostBootstrapReady::new(host.addr().clone()).unwrap();
            let mut cmd = Command::new(program.clone());
            let boot = Bootstrap::Host {
                addr: host.clone(),
                callback_addr: callback.callback_addr(),
                command: None, // use current binary
                config: None,
                exit_on_shutdown: false,
            };
            boot.to_env(&mut cmd);
            cmd.kill_on_drop(true);
            children.push(cmd.spawn().unwrap());
            ready.push(callback);
        }
        for callback in ready {
            callback.wait().await.unwrap();
        }

        let instance = testing::instance();
        let host_mesh =
            HostMeshRef::from_hosts(HostMeshId::singleton(Label::new("test").unwrap()), hosts);

        let proc_mesh = host_mesh
            .spawn(&testing::instance(), "test", extent!(gpus = 4), None, None)
            .await
            .unwrap();

        let actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn(&testing::instance(), "test", &())
            .await
            .unwrap();

        testactor::assert_mesh_shape(actor_mesh).await;

        HostMesh::take(host_mesh)
            .shutdown(&instance)
            .await
            .expect("hosts shutdown");
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_extrinsic_allocation() {
        let config = hyperactor_config::global::lock();
        execute_extrinsic_allocation(&config).await;
    }

    /// `HostMesh::shutdown` emits a `Shutdown::Success` status log once every
    /// host tears down cleanly with no failed hosts (see the `tracing::info!`
    /// in `HostMesh::shutdown`). Drive the full allocate-then-shutdown path and
    /// assert that the success log fired.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "tracing-test's #[traced_test] enters a span whose Entered guard is held across awaits; this is inherent to the macro and harmless in a test"
    )]
    #[traced_test]
    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_shutdown_succeeds() {
        let config = hyperactor_config::global::lock();
        execute_extrinsic_allocation(&config).await;

        assert!(
            logs_contain("Shutdown::Success"),
            "Shutdown::Success status log not found after shutting down host mesh"
        );
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_failing_proc_allocation() {
        let lock = hyperactor_config::global::lock();
        let _guard = lock.override_key(MESH_TAIL_LOG_LINES, 100);

        let program = crate::testresource::get("monarch/hyperactor_mesh/bootstrap");

        let hosts = vec![
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
        ];

        let mut children = Vec::new();
        let mut ready = Vec::new();
        for host in hosts.iter() {
            let callback = HostBootstrapReady::new(host.addr().clone()).unwrap();
            let mut cmd = Command::new(program.clone());
            let boot = Bootstrap::Host {
                addr: host.clone(),
                callback_addr: callback.callback_addr(),
                config: None,
                // The entire purpose of this is to fail:
                command: Some(BootstrapCommand::from("false")),
                exit_on_shutdown: false,
            };
            boot.to_env(&mut cmd);
            cmd.kill_on_drop(true);
            children.push(cmd.spawn().unwrap());
            ready.push(callback);
        }
        for callback in ready {
            callback.wait().await.unwrap();
        }
        let host_mesh =
            HostMeshRef::from_hosts(HostMeshId::singleton(Label::new("test").unwrap()), hosts);

        let instance = testing::instance();

        let err = host_mesh
            .spawn(&instance, "test", Extent::unity(), None, None)
            .await
            .unwrap_err();
        assert_matches!(
            err,
            crate::Error::ProcCreationError { state, .. }
            if matches!(state.status, resource::Status::Failed(ref msg) if msg.contains("failed to configure process: Ready(Terminal(Stopped { exit_code: 1"))
        );
    }

    #[cfg(fbcode_build)]
    #[assert_no_process_leak]
    #[tokio::test]
    async fn test_halting_proc_allocation() {
        let config = hyperactor_config::global::lock();
        let _guard1 = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(20));

        let program = crate::testresource::get("monarch/hyperactor_mesh/bootstrap");

        let hosts = vec![
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
            ProcAddr::instance(free_localhost_addr(), SERVICE_PROC_NAME),
        ];

        let mut children = Vec::new();
        let mut ready = Vec::new();

        for (index, host) in hosts.iter().enumerate() {
            let callback = HostBootstrapReady::new(host.addr().clone()).unwrap();
            let mut cmd = Command::new(program.clone());
            let command = if index == 0 {
                let mut command = BootstrapCommand::from("sleep");
                command.args.push("60".to_string());
                Some(command)
            } else {
                None
            };
            let boot = Bootstrap::Host {
                addr: host.clone(),
                callback_addr: callback.callback_addr(),
                config: None,
                command,
                exit_on_shutdown: false,
            };
            boot.to_env(&mut cmd);
            cmd.kill_on_drop(true);
            children.push(cmd.spawn().unwrap());
            ready.push(callback);
        }
        for callback in ready {
            callback.wait().await.unwrap();
        }
        let host_mesh =
            HostMeshRef::from_hosts(HostMeshId::singleton(Label::new("test").unwrap()), hosts);

        let instance = testing::instance();

        let err = host_mesh
            .spawn(&instance, "test", Extent::unity(), None, None)
            .await
            .unwrap_err();
        let statuses = err.into_proc_spawn_error().unwrap();
        assert_matches!(
            &statuses.materialized_iter(2).cloned().collect::<Vec<_>>()[..],
            &[Status::Timeout(_), Status::Running]
        );
    }

    #[cfg(fbcode_build)]
    #[assert_no_process_leak]
    #[tokio::test]
    async fn test_proc_mesh_stop_routes_to_originating_host_agents() {
        let instance = testing::instance();
        let mut host_mesh = testing::host_mesh(2).await;
        let mut proc_mesh = host_mesh
            .spawn(instance, "stop-routing", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");

        proc_mesh
            .stop(instance, "test complete".to_string())
            .await
            .expect("stop proc mesh");
        host_mesh
            .shutdown(instance)
            .await
            .expect("shutdown host mesh");
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_client_config_override() {
        let config = hyperactor_config::global::lock();
        let _guard1 = config.override_key(crate::bootstrap::MESH_BOOTSTRAP_ENABLE_PDEATHSIG, false);
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_mins(2),
        );
        let _guard3 = config.override_key(
            hyperactor::config::MESSAGE_DELIVERY_TIMEOUT,
            Duration::from_mins(1),
        );
        let _guard4 = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_mins(2));

        // Unset env vars that were mirrored by TestOverride, so child
        // processes don't inherit them. This allows Runtime layer to
        // override ClientOverride. SAFETY: Single-threaded test under
        // global config lock.
        unsafe {
            std::env::remove_var("HYPERACTOR_HOST_SPAWN_READY_TIMEOUT");
            std::env::remove_var("HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT");
        }

        let instance = testing::instance();

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();
        let proc_ids = proc_mesh
            .proc_ids()
            .map(|proc_addr| proc_addr.id().clone())
            .collect::<Vec<_>>();
        let unique_proc_ids = proc_ids.iter().collect::<std::collections::HashSet<_>>();

        assert_eq!(proc_ids.len(), 2);
        assert_eq!(unique_proc_ids.len(), proc_ids.len());

        let actor_mesh: ActorMesh<testactor::TestActor> =
            proc_mesh.spawn(instance, "test", &()).await.unwrap();

        let mut attrs_override = Attrs::new();
        attrs_override.set(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_mins(3),
        );
        actor_mesh
            .cast(
                instance,
                SetConfigAttrs(
                    bincode::serde::encode_to_vec(&attrs_override, bincode::config::legacy())
                        .unwrap(),
                ),
            )
            .unwrap();

        let (tx, mut rx) = instance.open_port();
        actor_mesh
            .cast(instance, GetConfigAttrs(tx.bind()))
            .unwrap();
        let actual_attrs = rx.recv().await.unwrap();
        let actual_attrs =
            bincode::serde::decode_from_slice::<Attrs, _>(&actual_attrs, bincode::config::legacy())
                .map(|(v, _)| v)
                .unwrap();

        assert_eq!(
            *actual_attrs
                .get(hyperactor::config::HOST_SPAWN_READY_TIMEOUT)
                .unwrap(),
            Duration::from_mins(3)
        );
        assert_eq!(
            *actual_attrs
                .get(hyperactor::config::MESSAGE_DELIVERY_TIMEOUT)
                .unwrap(),
            Duration::from_mins(1)
        );

        let _ = hm.shutdown(instance).await;
    }

    // ---- HM-* invariant tests ----
    //
    // HM-1 (attach-complete) is covered by
    // `test_attach_to_an_offered_host_pairs_and_configures` below, and across
    // processes by Python's `test_config_propagates_to_host_agent`
    // (`test_python_actors.py`), which observes the pushed config in a worker.
    //
    // `test_pairing_failures_name_hosts_behind_one_gateway` and
    // `test_attach_fails_closed_on_unreachable_host` below cover HM-2,
    // HM-3, and HM-4 with one fixture
    // — `attach()` against a host address with no listener. Because
    // `testing::TestRootClient::handle::<MeshFailure>` panics on any
    // supervision event, a passing test is itself the HM-3
    // observation: no `Undeliverable<MessageEnvelope>` reached the
    // root client (had the bounce escaped, the test would panic).
    // The tests after them cover pairing (HM-2, HM-4, HM-5) against
    // hosts in this process, and against hosts the test answers itself.

    /// HM-4: two hosts behind one gateway share a channel address, and their
    /// pairing failures still name each host by its full address.
    #[tokio::test]
    async fn test_pairing_failures_name_hosts_behind_one_gateway() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            crate::config::MESH_ATTACH_CONFIG_TIMEOUT,
            Duration::from_millis(500),
        );

        let instance = testing::instance();
        let gateway = free_localhost_addr();
        let hosts: Vec<ProcAddr> = ["first", "second"]
            .into_iter()
            .map(|route| {
                let via = ProcId::instance(Label::strip(route)).uid().clone();
                ProcAddr::new(
                    ProcId::instance(Label::strip(SERVICE_PROC_NAME)),
                    hyperactor::Location::from(gateway.clone()).with_via(via),
                )
            })
            .collect();

        let id = HostMeshId::instance(Label::new("hm_gateway").unwrap());
        let pairing_err = match HostMesh::attach(instance, id, hosts.clone()).await {
            Err(crate::Error::PairingFailed(e)) => e,
            Err(other) => panic!("expected PairingFailed, got: {other:?}"),
            Ok(_) => panic!("HM-2: attach must fail when no host answers"),
        };

        // Both share the gateway's channel address, so only the full
        // address tells them apart.
        let mut failed: Vec<ProcAddr> = pairing_err
            .failures
            .iter()
            .map(|(proc_addr, failure)| {
                assert_eq!(proc_addr.addr(), &gateway);
                assert!(failure.is_timeout(), "a host that never answers times out");
                proc_addr.clone()
            })
            .collect();
        failed.sort_by_key(ToString::to_string);
        let mut expected = hosts;
        expected.sort_by_key(ToString::to_string);
        assert_eq!(failed, expected, "HM-4: each failure names its own host");
    }

    /// HM-4: of two hosts behind one gateway, only the one whose
    /// acknowledgement never arrived is reported, by its full address, with
    /// the timeout cause.
    #[test]
    fn test_unacknowledged_hosts_names_only_the_silent_host() {
        let gateway = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let routed = |route: &str| {
            let via = ProcId::instance(Label::strip(route)).uid().clone();
            ProcAddr::new(
                ProcId::instance(Label::strip(SERVICE_PROC_NAME)),
                hyperactor::Location::from(gateway.clone()).with_via(via),
            )
        };
        let hosts = vec![
            (gateway.clone(), routed("first")),
            (gateway.clone(), routed("second")),
        ];

        let failures = unacknowledged_hosts(&hosts, [false, true]);

        assert_eq!(failures.len(), 1, "the acknowledging host is not reported");
        let (host_addr, proc_addr, failure) = &failures[0];
        assert_eq!(host_addr, &gateway);
        assert_eq!(proc_addr, &hosts[1].1, "the silent host, not the other");
        assert!(failure.is_timeout());
    }

    /// HM-2 / HM-3 / HM-4: `attach()` against an unreachable host
    /// returns a structured `Err` that names the failing host, and
    /// the calling actor stays alive (no supervision crash from a
    /// bounce on the request path).
    #[tokio::test]
    async fn test_attach_fails_closed_on_unreachable_host() {
        let config = hyperactor_config::global::lock();
        // Shorten the shared pairing deadline so the test doesn't wait out
        // the 60 s default.
        let _guard = config.override_key(
            crate::config::MESH_ATTACH_CONFIG_TIMEOUT,
            Duration::from_millis(500),
        );

        let instance = testing::instance();

        // `free_localhost_addr` binds a TCP port and immediately
        // drops the listener. SO_REUSEADDR + no further bind means
        // sends to this address never connect — exactly the
        // production-shape failure mode.
        let unreachable = free_localhost_addr();

        let id = HostMeshId::instance(Label::new("hm_test").unwrap());
        let result = HostMesh::attach(
            instance,
            id,
            vec![ProcAddr::instance(unreachable.clone(), SERVICE_PROC_NAME)],
        )
        .await;

        // HM-2: attach returns Err when a host doesn't pair.
        let err = match result {
            Ok(_) => panic!("HM-2: attach must fail when a host is unreachable"),
            Err(e) => e,
        };

        // HM-4: the structured error names the failing host, at pairing.
        let pairing_err = match err {
            crate::Error::PairingFailed(e) => e,
            other => panic!("expected PairingFailed, got: {other:?}"),
        };
        assert_eq!(pairing_err.failures.len(), 1);
        let (failed_host, failure) = &pairing_err.failures[0];
        assert_eq!(
            failed_host.addr(),
            &unreachable,
            "HM-4: failure entry must identify the unreachable host"
        );
        // Intentionally do NOT pin the variant — the contract commits
        // to per-host identity and to whether the host timed out, not to
        // a specific failure-mode subtype (see PairingFailure's doc).
        assert!(failure.is_timeout(), "HM-4: an unreachable host times out");

        // HM-3: the test process getting here without panicking is
        // itself the assertion. `TestRootClient::handle::<MeshFailure>`
        // panics on supervision events; if the request bounce had
        // escaped through `Undeliverable<MessageEnvelope>`, the
        // root-client's default delivery-failure handling would
        // surface an `UndeliverableMessageError::DeliveryFailure`,
        // supervision would fire, and we wouldn't be here.
    }

    // ---- Pairing (HM-2, HM-4, HM-5, HM-6) ----

    /// How long a pairing test waits for something that must happen.
    const PAIRING_WAIT: Duration = Duration::from_secs(10);
    /// How long a pairing test watches for a message that must not arrive.
    const PAIRING_QUIET: Duration = Duration::from_millis(500);

    /// Start a worker's host in this process, offered for attach as the
    /// worker loop offers it, at `location`.
    async fn offered_host(location: ChannelAddr) -> crate::bootstrap::OfferedHost {
        crate::bootstrap::host_for_attach(crate::bootstrap::HostSpec::new(
            ProcAddr::new(service_proc_id(), location.into()),
            Gateway::new(),
        ))
        .await
        .unwrap()
    }

    /// Post one offer of the host's agent, reporting its outcome to
    /// `accepted`, as the worker loop does.
    fn accept(
        host: &crate::bootstrap::OfferedHost,
        accepted: &hyperactor::PortHandle<rendezvous::Accepted<ActorAddr>>,
    ) -> Result<(), rendezvous::AcceptError> {
        host.offers.accept(
            &host.client,
            host.agent.bind::<HostAgent>(),
            accepted.bind(),
        )
    }

    /// The single pairing failure in `error`.
    fn only_pairing_failure(error: crate::Error) -> (ProcAddr, PairingFailure) {
        let crate::Error::PairingFailed(mut pairing) = error else {
            panic!("expected PairingFailed, got: {error:?}");
        };
        assert_eq!(pairing.failures.len(), 1, "{pairing}");
        pairing.failures.pop().unwrap()
    }

    /// Assert that `failure` is a refusal containing `reason`, which never
    /// counts as a timeout (HM-4).
    fn assert_refused(failure: &PairingFailure, reason: &str) {
        match failure {
            PairingFailure::Connect(ConnectError::Rejected { reason: actual }) => {
                assert!(actual.contains(reason), "unexpected reason: {actual}")
            }
            other => panic!("expected a refusal containing {reason:?}, got {other:?}"),
        }
        assert!(!failure.is_timeout(), "a refusal is not a timeout");
    }

    /// Post a pairing request to `host`'s agent from `raw`, with a chosen
    /// request number and protocol, bypassing `connect`. Use a connector of
    /// its own, so its numbers don't collide with `connect`'s process-wide
    /// counter.
    fn post_request(
        raw: &hyperactor::Client,
        host: &ProcAddr,
        number: u64,
        protocol: &str,
    ) -> hyperactor::mailbox::OncePortReceiver<rendezvous::ConnectReply> {
        let mut requests = ActorRef::<rendezvous::RendezvousLike>::attest(
            host_agent_ref(host.clone()).actor_addr().clone(),
        )
        .port::<rendezvous::RendezvousRequest>();
        requests.return_undeliverable(false);
        let (reply, reply_rx) = raw.open_once_port::<rendezvous::ConnectReply>();
        requests.post(
            raw,
            rendezvous::RendezvousRequest::Connect(Box::new(rendezvous::ConnectRequest {
                id: rendezvous::ConnectRequestId {
                    connector: raw.self_addr().clone(),
                    number,
                },
                protocol: protocol.to_string(),
                value: wirevalue::Any::serialize(raw.self_addr()).unwrap(),
                wait: PAIRING_WAIT * 3,
                reply: reply.bind(),
            })),
        );
        reply_rx
    }

    /// Assert that `reply` is a protocol mismatch, which the agent answers at
    /// once.
    fn assert_mismatch(reply: &rendezvous::ConnectReply) {
        assert!(
            matches!(reply, rendezvous::ConnectReply::Rejected { reason } if reason.contains("protocol mismatch")),
            "got {reply:?}"
        );
    }

    /// Hosts this test answers itself: every message to any proc at their
    /// one channel address arrives on `rx`.
    struct FakeHosts {
        hosts: Vec<ProcAddr>,
        rx: hyperactor::channel::ChannelRx<hyperactor::mailbox::MessageEnvelope>,
    }

    impl FakeHosts {
        fn new(count: usize) -> Self {
            Self::at(count, |addr, _| addr.into())
        }

        /// Hosts behind one gateway, each on its own route below it, so all
        /// share the gateway's channel address.
        fn behind_one_gateway(count: usize) -> Self {
            Self::at(count, |addr, index| {
                let route = ProcId::instance(Label::strip(&format!("route{index}")));
                hyperactor::Location::from(addr).with_via(route.uid().clone())
            })
        }

        fn at(count: usize, location: impl Fn(ChannelAddr, usize) -> hyperactor::Location) -> Self {
            let (addr, rx) = hyperactor::channel::serve::<hyperactor::mailbox::MessageEnvelope>(
                ChannelAddr::any(ChannelTransport::Unix),
            )
            .unwrap();
            let hosts = (0..count)
                .map(|index| ProcAddr::new(service_proc_id(), location(addr.clone(), index)))
                .collect();
            Self { hosts, rx }
        }

        /// The next message at these hosts, or `None` if none arrives in
        /// `wait`.
        async fn next(&mut self, wait: Duration) -> Option<hyperactor::mailbox::MessageEnvelope> {
            use hyperactor::channel::Rx;
            tokio::time::timeout(wait, self.rx.recv())
                .await
                .ok()
                .map(|envelope| envelope.unwrap())
        }

        /// The next pairing request, with the host it was sent to. Panics if
        /// another message arrives first, or none in `PAIRING_WAIT`.
        async fn next_request(&mut self) -> (ProcAddr, rendezvous::ConnectRequest) {
            let envelope = self.next(PAIRING_WAIT).await.expect("a pairing request");
            match envelope.deserialized::<rendezvous::RendezvousRequest>() {
                Ok(rendezvous::RendezvousRequest::Connect(request)) => {
                    (envelope.dest().actor_addr().proc_addr(), *request)
                }
                other => panic!("expected a pairing request, got {other:?}"),
            }
        }
    }

    /// Answer a pairing request from `cx`, the client that posted it.
    fn answer(
        cx: &impl context::Actor,
        request: rendezvous::ConnectRequest,
        reply: rendezvous::ConnectReply,
    ) {
        request.reply.post(cx, reply);
    }

    /// The reply of a host that pairs, offering its agent.
    fn paired(host: &ProcAddr) -> rendezvous::ConnectReply {
        rendezvous::ConnectReply::Paired {
            value: wirevalue::Any::serialize(&host_agent_ref(host.clone())).unwrap(),
        }
    }

    /// HM-4, HM-5: a host not started for attach, as for a mesh-allocated
    /// host, refuses at once, and attach fails at pairing, naming it, without
    /// timing out.
    #[tokio::test]
    async fn test_attach_to_an_unoffered_host_fails_at_pairing() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let (agent, _shutdown) = crate::bootstrap::host(crate::bootstrap::HostSpec::new(
            ProcAddr::new(
                service_proc_id(),
                ChannelAddr::any(ChannelTransport::Unix).into(),
            ),
            Gateway::new(),
        ))
        .await
        .unwrap();
        let host = agent.actor_addr().proc_addr();

        let id = HostMeshId::instance(Label::new("hm_unoffered").unwrap());
        let error = HostMesh::attach(instance, id, vec![host.clone()])
            .await
            .err()
            .expect("HM-5: an unoffered host can't be attached");
        let (failed, failure) = only_pairing_failure(error);
        assert_eq!(failed, host, "HM-4: the failure names the host");
        assert_refused(&failure, "host is not offered for attach");
    }

    /// HM-5: an offer to a host not started for attach fails with the
    /// reason its agent refuses requests, so whoever posted it gets an
    /// answer.
    #[tokio::test]
    async fn test_an_offer_to_an_unoffered_host_fails() {
        let instance = testing::instance();
        let (agent, _shutdown) = crate::bootstrap::host(crate::bootstrap::HostSpec::new(
            ProcAddr::new(
                service_proc_id(),
                ChannelAddr::any(ChannelTransport::Unix).into(),
            ),
            Gateway::new(),
        ))
        .await
        .unwrap();
        // Production code keeps no offer handle for an unoffered agent. The
        // test opens one on the agent's handle and drops its state.
        let (_, offers) = rendezvous::RendezvousState::<HostAttachProtocol>::open(agent.clone(), 1);
        let (accepted, mut results) = instance.open_port::<rendezvous::Accepted<ActorAddr>>();

        // The handle's own state is open, so `accept` posts the offer.
        offers
            .accept(instance, agent.bind::<HostAgent>(), accepted.bind())
            .unwrap();
        let result = tokio::time::timeout(PAIRING_WAIT, results.recv())
            .await
            .expect("the agent answers the offer")
            .unwrap();
        assert_eq!(
            result,
            rendezvous::Accepted::Failed {
                reason: "host is not offered for attach".to_string()
            }
        );
    }

    /// HM-5: a host not started for attach still refuses with that reason
    /// once it has handled `ShutdownHost`. Its rendezvous closed in `init`,
    /// and closing it again does nothing.
    #[tokio::test]
    async fn test_an_unoffered_host_keeps_its_reason_after_shutdown() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let (agent, _shutdown) = crate::bootstrap::host(crate::bootstrap::HostSpec::new(
            ProcAddr::new(
                service_proc_id(),
                ChannelAddr::any(ChannelTransport::Unix).into(),
            ),
            Gateway::new(),
        ))
        .await
        .unwrap();
        let address = agent.actor_addr().proc_addr();
        let raw = instance.proc().client("raw");

        let (ack, mut acks) = raw.open_port::<usize>();
        agent
            .try_post(
                &raw,
                host_agent::ShutdownHost {
                    timeout: Duration::from_secs(5),
                    max_in_flight: 1,
                    rank: crate::resource::Rank::new(0),
                    ack: ack.bind(),
                },
            )
            .unwrap();
        tokio::time::timeout(PAIRING_WAIT, acks.recv())
            .await
            .unwrap()
            .unwrap();

        // The transport is still up, so attach reaches the agent.
        let error = pair_with_hosts(instance, std::slice::from_ref(&address))
            .await
            .expect_err("HM-5: an unoffered host can't be paired");
        let (failed, failure) = only_pairing_failure(error);
        assert_eq!(failed, address);
        assert_refused(&failure, "host is not offered for attach");
    }

    /// RDV-7, HM-5: an agent that has handled `ShutdownHost` rejects the
    /// request waiting in its queue at once, and refuses later ones, while
    /// its transport is still up.
    #[tokio::test]
    async fn test_a_host_shutting_down_refuses_waiting_and_new_requests() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let host = offered_host(ChannelAddr::any(ChannelTransport::Unix)).await;
        let address = host.agent.actor_addr().proc_addr();
        let raw = instance.proc().client("raw");

        // With no offer, the first request waits in the queue. The second,
        // posted after it on the same port, is rejected at once; its reply
        // shows the agent handled the first, which must not have been
        // answered.
        let waiting = post_request(&raw, &address, 1, HostAttachProtocol::typename()).recv();
        tokio::pin!(waiting);
        let mismatch = post_request(&raw, &address, 2, "another protocol");
        let reply = tokio::time::timeout(PAIRING_WAIT, mismatch.recv())
            .await
            .unwrap()
            .unwrap();
        assert_mismatch(&reply);
        assert!(
            futures::poll!(&mut waiting).is_pending(),
            "the first request is still waiting"
        );

        let (ack, mut acks) = raw.open_port::<usize>();
        host.agent
            .try_post(
                &raw,
                host_agent::ShutdownHost {
                    timeout: Duration::from_secs(5),
                    max_in_flight: 1,
                    rank: crate::resource::Rank::new(0),
                    ack: ack.bind(),
                },
            )
            .unwrap();
        let reply = tokio::time::timeout(PAIRING_WAIT, waiting)
            .await
            .expect("RDV-7: the waiting request is rejected at once")
            .unwrap();
        assert!(
            matches!(&reply, rendezvous::ConnectReply::Rejected { reason } if reason == "host is shutting down"),
            "got {reply:?}"
        );
        tokio::time::timeout(PAIRING_WAIT, acks.recv())
            .await
            .unwrap()
            .unwrap();

        // The transport is still up, so a new attach is refused rather than
        // left to time out.
        let error = pair_with_hosts(instance, std::slice::from_ref(&address))
            .await
            .expect_err("HM-5: a host shutting down can't be paired");
        let (failed, failure) = only_pairing_failure(error);
        assert_eq!(failed, address);
        assert_refused(&failure, "host is shutting down");
    }

    /// HM-5, RDV-7, RDV-10: once shutdown begins, an offer posted before it
    /// fails, and the worker loop's next `accept`, after a pairing that
    /// committed just before, posts nothing.
    #[tokio::test]
    async fn test_accepting_stops_when_host_shutdown_begins() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let host = offered_host(ChannelAddr::any(ChannelTransport::Unix)).await;
        let address = host.agent.actor_addr().proc_addr();
        let (accepted, mut results) = host.client.open_port::<rendezvous::Accepted<ActorAddr>>();

        accept(&host, &accepted).unwrap();
        pair_with_hosts(instance, std::slice::from_ref(&address))
            .await
            .unwrap();
        let result = tokio::time::timeout(PAIRING_WAIT, results.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result,
            rendezvous::Accepted::Paired {
                peer: instance.self_addr().clone()
            },
            "the worker learns the client's address"
        );

        // An accept before shutdown begins: the offer fails.
        accept(&host, &accepted).unwrap();
        let (ack, mut acks) = host.client.open_port::<usize>();
        host.agent
            .try_post(
                &host.client,
                host_agent::ShutdownHost {
                    timeout: Duration::from_secs(5),
                    max_in_flight: 1,
                    rank: crate::resource::Rank::new(0),
                    ack: ack.bind(),
                },
            )
            .unwrap();
        let result = tokio::time::timeout(PAIRING_WAIT, results.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result,
            rendezvous::Accepted::Failed {
                reason: "host is shutting down".to_string()
            }
        );
        tokio::time::timeout(PAIRING_WAIT, acks.recv())
            .await
            .unwrap()
            .unwrap();

        // An accept after: nothing is posted, so nothing is left to take.
        assert!(matches!(
            accept(&host, &accepted),
            Err(rendezvous::AcceptError::Delivery(_))
        ));
        let error = pair_with_hosts(instance, std::slice::from_ref(&address))
            .await
            .expect_err("no offer is left");
        assert_refused(&only_pairing_failure(error).1, "host is shutting down");
    }

    /// HM-2: a host that pairs but never acknowledges the configuration
    /// fails the attach with `ConfigPushFailed`, and no mesh is owned.
    #[tokio::test]
    async fn test_a_host_that_pairs_but_never_configures_fails_attach() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            crate::config::MESH_ATTACH_CONFIG_TIMEOUT,
            Duration::from_secs(1),
        );
        let instance = testing::instance();
        let mut fake = FakeHosts::new(1);
        let hosts = fake.hosts.clone();

        let id = HostMeshId::instance(Label::new("hm_unconfigured").unwrap());
        let (result, ()) = tokio::join!(HostMesh::attach(instance, id, hosts.clone()), async {
            let (host, request) = fake.next_request().await;
            answer(instance, request, paired(&host));
        });
        let push = match result {
            Err(crate::Error::ConfigPushFailed(push)) => push,
            Err(other) => panic!("expected ConfigPushFailed, got: {other:?}"),
            Ok(_) => panic!("HM-2: attach must fail when a host never configures"),
        };
        assert_eq!(push.failures.len(), 1);
        let (_, failed, failure) = &push.failures[0];
        assert_eq!(failed, &hosts[0]);
        assert!(failure.is_timeout());
    }

    /// HM-2: of two hosts, one pairs and the other refuses. Attach fails at
    /// pairing, naming only the refusing host, and the paired host receives
    /// no configuration.
    #[tokio::test]
    async fn test_a_refused_pairing_configures_no_host() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let mut fake = FakeHosts::new(2);
        let hosts = fake.hosts.clone();

        let id = HostMeshId::instance(Label::new("hm_one_refuses").unwrap());
        let (result, ()) = tokio::join!(HostMesh::attach(instance, id, hosts.clone()), async {
            for _ in 0..2 {
                let (host, request) = fake.next_request().await;
                let reply = if host == hosts[0] {
                    paired(&host)
                } else {
                    rendezvous::ConnectReply::Rejected {
                        reason: "host is not offered for attach".to_string(),
                    }
                };
                answer(instance, request, reply);
            }
        });
        let (failed, failure) = only_pairing_failure(result.err().expect("HM-2"));
        assert_eq!(failed, hosts[1]);
        assert_refused(&failure, "host is not offered for attach");
        assert!(
            fake.next(PAIRING_QUIET).await.is_none(),
            "HM-2: a pairing failure pushes no configuration"
        );
    }

    /// HM-4: workers whose own location has no token still
    /// start. Attaching through such a location fails at pairing with an
    /// address error naming the host. HM-6: a wildcard worker attached at a
    /// dialable address attaches, and the mesh addresses its agent there,
    /// not at the wildcard location the agent offers.
    #[tokio::test]
    async fn test_workers_at_locations_without_tokens_start() {
        // Attach reads `MESH_ATTACH_CONFIG_TIMEOUT`; hold it at its default.
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let directory = tempfile::tempdir().unwrap();
        let question =
            ChannelAddr::from_zmq_url(&format!("ipc://{}/worker?1", directory.path().display()))
                .unwrap();
        let question = offered_host(question).await;
        let question = question.agent.actor_addr().proc_addr();
        let error = pair_with_hosts(instance, std::slice::from_ref(&question))
            .await
            .expect_err("a location containing '?' has no token");
        let (failed, failure) = only_pairing_failure(error);
        assert_eq!(failed, question);
        assert!(matches!(failure, PairingFailure::Address(_)), "{failure:?}");

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let wildcard = ChannelAddr::from_zmq_url(&format!("tcp://0.0.0.0:{port}")).unwrap();
        let wildcard = offered_host(wildcard).await;
        let id = wildcard.agent.actor_addr().proc_id().clone();
        let at = |location: &str| {
            ProcAddr::new(
                id.clone(),
                ChannelAddr::from_zmq_url(location).unwrap().into(),
            )
        };

        let unspecified = at(&format!("tcp://0.0.0.0:{port}"));
        let error = pair_with_hosts(instance, std::slice::from_ref(&unspecified))
            .await
            .expect_err("a wildcard location has no token");
        let (failed, failure) = only_pairing_failure(error);
        assert_eq!(failed, unspecified);
        assert!(matches!(failure, PairingFailure::Address(_)), "{failure:?}");

        let (accepted, _results) = wildcard
            .client
            .open_port::<rendezvous::Accepted<ActorAddr>>();
        accept(&wildcard, &accepted).unwrap();
        let reachable = at(&format!("tcp://127.0.0.1:{port}"));
        let dialed = host_agent_ref(reachable.clone());
        assert_ne!(
            wildcard.agent.bind::<HostAgent>().actor_addr(),
            dialed.actor_addr(),
            "the offered and dialed agent addresses must differ"
        );
        let mesh_id = HostMeshId::instance(Label::new("hm_wildcard").unwrap());
        let attached = HostMesh::attach(instance, mesh_id, vec![reachable]).await;
        // The host is in this process, so its configuration push installed a
        // client override here. Remove it before anything else can fail.
        hyperactor_config::global::clear(hyperactor_config::global::Source::ClientOverride);
        let mut mesh = attached.expect("a wildcard worker attaches at a dialable address");
        let agents: Vec<_> = mesh.host_agent_mesh.values().collect();
        assert_eq!(agents.len(), 1);
        assert_eq!(
            agents[0].actor_addr(),
            dialed.actor_addr(),
            "HM-6: the mesh addresses the agent where the client reached it"
        );
        let _ = mesh.shutdown(instance).await;
    }

    /// Neither side's rendezvous settings limit attach. The agent's
    /// rendezvous keeps two requests waiting at once, with a queue limit of
    /// one and a maximum wait of zero configured, and pairs both. The
    /// caller asks the agent to hold the request for the full time left,
    /// with a maximum wait of zero and a reply margin as large as the
    /// budget configured.
    #[tokio::test]
    async fn test_rendezvous_settings_add_no_attach_limit() {
        let budget = Duration::from_secs(4);
        let config = hyperactor_config::global::lock();
        let _timeout = config.override_key(crate::config::MESH_ATTACH_CONFIG_TIMEOUT, budget);
        let _max_wait = config.override_key(
            hyperactor_remote::config::RENDEZVOUS_MAX_WAIT,
            Duration::ZERO,
        );
        let _max_queued = config.override_key(hyperactor_remote::config::RENDEZVOUS_MAX_QUEUED, 1);
        let _margin =
            config.override_key(hyperactor_remote::config::RENDEZVOUS_REPLY_MARGIN, budget);
        let instance = testing::instance();
        let host = offered_host(ChannelAddr::any(ChannelTransport::Unix)).await;
        let address = host.agent.actor_addr().proc_addr();
        let (accepted, _results) = host.client.open_port::<rendezvous::Accepted<ActorAddr>>();
        let raw = instance.proc().client("raw");

        // The agent: the mismatch, posted after both requests on the same
        // port, is answered only after the agent handled both. Neither is
        // refused, for a full queue or a wait above the maximum, before the
        // offers arrive.
        let first = post_request(&raw, &address, 1, HostAttachProtocol::typename()).recv();
        let second = post_request(&raw, &address, 2, HostAttachProtocol::typename()).recv();
        tokio::pin!(first, second);
        let mismatch = post_request(&raw, &address, 3, "another protocol");
        let reply = tokio::time::timeout(PAIRING_WAIT, mismatch.recv())
            .await
            .unwrap()
            .unwrap();
        assert_mismatch(&reply);
        tokio::time::sleep(PAIRING_QUIET).await;
        assert!(futures::poll!(&mut first).is_pending(), "the first waits");
        assert!(futures::poll!(&mut second).is_pending(), "the second waits");
        accept(&host, &accepted).unwrap();
        accept(&host, &accepted).unwrap();
        for waiting in [first, second] {
            let reply = tokio::time::timeout(PAIRING_WAIT, waiting)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(reply, rendezvous::ConnectReply::Paired { .. }),
                "got {reply:?}"
            );
        }

        // The caller's deadline is at least one budget after `started`.
        // The request went out before it arrived here, so it must carry at
        // least the time left now. Using the configured reply margin would
        // give the agent at most half the budget.
        let mut fake = FakeHosts::new(1);
        let hosts = fake.hosts.clone();
        let started = tokio::time::Instant::now();
        let (result, ()) = tokio::join!(pair_with_hosts(instance, &hosts), async {
            let (host, request) = fake.next_request().await;
            assert!(
                request.wait >= budget.saturating_sub(started.elapsed()),
                "request asks for {:?}, less than the time left",
                request.wait
            );
            assert!(
                request.wait > budget / 2,
                "request asks for {:?}",
                request.wait
            );
            answer(instance, request, paired(&host));
        });
        result.unwrap();
    }

    /// A `MESH_ATTACH_CONFIG_TIMEOUT` the clock can't add fails a
    /// non-empty attach before any pairing request is posted. An empty
    /// attach still returns its zero-rank mesh.
    #[tokio::test]
    async fn test_an_unschedulable_attach_timeout_posts_nothing() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(crate::config::MESH_ATTACH_CONFIG_TIMEOUT, Duration::MAX);
        let instance = testing::instance();
        let mut fake = FakeHosts::new(1);

        let id = HostMeshId::instance(Label::new("hm_overflow").unwrap());
        let error = HostMesh::attach(instance, id, fake.hosts.clone())
            .await
            .err()
            .expect("the deadline can't be represented");
        assert!(
            matches!(error, crate::Error::ConfigurationError(_))
                && error.to_string().contains("MESH_ATTACH_CONFIG_TIMEOUT"),
            "got {error:?}"
        );
        assert!(
            fake.next(PAIRING_QUIET).await.is_none(),
            "no pairing request is posted"
        );

        let id = HostMeshId::instance(Label::new("hm_empty").unwrap());
        let mesh = HostMesh::attach(instance, id, Vec::new()).await.unwrap();
        assert_eq!(mesh.region().num_ranks(), 0);
    }

    /// HM-4: every host's pairing request is posted before any reply is
    /// released. The hosts withhold all replies until each has a request,
    /// which a driver capped at 128 or ordered by host never reaches. Then
    /// one silent host is reported, as timed out, and every other pairs.
    #[tokio::test]
    async fn test_every_pairing_request_is_posted_before_any_reply() {
        const HOSTS: usize = 130;
        const SILENT: usize = 7;
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            crate::config::MESH_ATTACH_CONFIG_TIMEOUT,
            Duration::from_secs(5),
        );
        let instance = testing::instance();
        let mut fake = FakeHosts::new(HOSTS);
        let hosts = fake.hosts.clone();

        let (result, ()) = tokio::join!(pair_with_hosts(instance, &hosts), async {
            let mut requests = Vec::new();
            while requests.len() < HOSTS {
                let request = tokio::time::timeout(Duration::from_secs(3), fake.next_request())
                    .await
                    .expect("every request is posted before any reply");
                requests.push(request);
            }
            for (host, request) in requests {
                if host != hosts[SILENT] {
                    answer(instance, request, paired(&host));
                }
            }
        });
        let (failed, failure) = only_pairing_failure(result.expect_err("one host is silent"));
        assert_eq!(failed, hosts[SILENT], "HM-4: only the silent host");
        assert!(failure.is_timeout(), "a silent host times out");
    }

    /// HM-1: attach to a host its worker loop offers pairs and installs the
    /// client's configuration. The worker learns the client's address.
    #[tokio::test]
    async fn test_attach_to_an_offered_host_pairs_and_configures() {
        let _config = hyperactor_config::global::lock();
        let instance = testing::instance();
        let host = offered_host(ChannelAddr::any(ChannelTransport::Unix)).await;
        let address = host.agent.actor_addr().proc_addr();
        let (accepted, mut results) = host.client.open_port::<rendezvous::Accepted<ActorAddr>>();
        accept(&host, &accepted).unwrap();

        let id = HostMeshId::instance(Label::new("hm_offered").unwrap());
        let attached = HostMesh::attach(instance, id, vec![address.clone()]).await;
        // The host is in this process, so its configuration push installed a
        // client override here. Remove it before anything else can fail.
        hyperactor_config::global::clear(hyperactor_config::global::Source::ClientOverride);
        let mut mesh = attached.expect("HM-1: an offered host attaches");

        let agents: Vec<_> = mesh.host_agent_mesh.values().collect();
        assert_eq!(agents.len(), 1);
        assert_eq!(
            agents[0].actor_addr(),
            host_agent_ref(address).actor_addr(),
            "the mesh addresses the agent at the host's address"
        );
        let result = tokio::time::timeout(PAIRING_WAIT, results.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result,
            rendezvous::Accepted::Paired {
                peer: instance.self_addr().clone()
            }
        );
        let _ = mesh.shutdown(instance).await;
    }

    /// HM-4: two hosts behind one gateway share a channel address. Both pair
    /// and neither acknowledges the configuration, and the config push
    /// failures still name each host by its full address.
    #[tokio::test]
    async fn test_config_push_failures_name_hosts_behind_one_gateway() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            crate::config::MESH_ATTACH_CONFIG_TIMEOUT,
            Duration::from_secs(1),
        );
        let instance = testing::instance();
        let mut fake = FakeHosts::behind_one_gateway(2);
        let hosts = fake.hosts.clone();
        let gateway = hosts[0].addr().clone();

        let id = HostMeshId::instance(Label::new("hm_gateway_config").unwrap());
        let (result, ()) = tokio::join!(HostMesh::attach(instance, id, hosts.clone()), async {
            for _ in 0..2 {
                let (host, request) = fake.next_request().await;
                answer(instance, request, paired(&host));
            }
        });
        let push = match result {
            Err(crate::Error::ConfigPushFailed(push)) => push,
            Err(other) => panic!("expected ConfigPushFailed, got: {other:?}"),
            Ok(_) => panic!("HM-2: attach must fail when no host acknowledges"),
        };

        // Both share the gateway's channel address, so only the full address
        // tells them apart.
        let mut failed: Vec<ProcAddr> = push
            .failures
            .iter()
            .map(|(host_addr, proc_addr, failure)| {
                assert_eq!(host_addr, &gateway);
                assert!(failure.is_timeout());
                proc_addr.clone()
            })
            .collect();
        failed.sort_by_key(ToString::to_string);
        let mut expected = hosts;
        expected.sort_by_key(ToString::to_string);
        assert_eq!(failed, expected, "HM-4: each failure names its own host");
    }

    /// The token attach forms for each agent names the same actor the
    /// attached mesh addresses, for each of these location forms.
    #[test]
    fn test_each_agents_token_names_the_agent_the_mesh_addresses() {
        let mut locations: Vec<hyperactor::Location> = [
            "tcp://127.0.0.1:26600",
            "tcp://127.0.0.1:4444@tcp://0.0.0.0:4444",
            "metatls://worker-fqdn:443",
            "vsock://3:2345",
            "ipc:///tmp/worker.sock",
        ]
        .into_iter()
        .map(|location| ChannelAddr::from_zmq_url(location).unwrap().into())
        .collect();
        if cfg!(target_os = "linux") {
            locations.extend(
                ["ipc://@worker", "ipc://@@@worker"]
                    .into_iter()
                    .map(|location| ChannelAddr::from_zmq_url(location).unwrap().into()),
            );
        }
        locations.extend(
            [
                "tls://worker-fqdn:443",
                "quic://worker-fqdn:443",
                "metaquic://worker-fqdn:443",
                "vsock:///tmp/vmm.sock:2345",
            ]
            .into_iter()
            .map(|location| location.parse::<hyperactor::Location>().unwrap()),
        );
        let route = ProcId::instance(Label::strip("leaf")).uid().clone();
        locations.push(
            hyperactor::Location::from(ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap())
                .with_via(route),
        );

        for location in locations {
            let agent = host_agent_ref(ProcAddr::new(service_proc_id(), location.clone()));
            let token = RendezvousAddr::try_from(agent.actor_addr().clone())
                .unwrap_or_else(|error| panic!("{location}: {error}"));
            assert_eq!(token.actor_addr(), agent.actor_addr(), "{location}");
        }
    }

    /// HM-4: a pairing failure's message line starts with the host's core
    /// address, as a configuration failure's does for the same host, and its
    /// header keeps "during attach on N host(s)".
    #[test]
    fn test_pairing_and_configuration_lines_start_with_the_same_address() {
        let gateway = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let via = ProcId::instance(Label::strip("leaf")).uid().clone();
        let host = ProcAddr::new(
            ProcId::instance(Label::strip(SERVICE_PROC_NAME)),
            hyperactor::Location::from(gateway.clone()).with_via(via),
        );
        let agent = host_agent_ref(host.clone());

        let pairing = PairingError {
            failures: vec![(
                agent.actor_addr().proc_addr(),
                PairingFailure::Connect(ConnectError::TimedOut),
            )],
        }
        .to_string();
        let configuration = ConfigPushError {
            failures: vec![(
                agent.actor_addr().addr().clone(),
                agent.actor_addr().proc_addr(),
                ConfigPushFailure::ReplyTimedOut,
            )],
        }
        .to_string();

        assert!(
            pairing.starts_with("pairing failed during attach on 1 host(s)"),
            "{pairing}"
        );
        let prefix = format!("  - {gateway}: ");
        for message in [&pairing, &configuration] {
            let line = message.lines().nth(1).unwrap();
            assert!(line.starts_with(&prefix), "{line}");
        }
        assert_eq!(
            pairing.lines().nth(1).unwrap(),
            format!(
                "  - {gateway}: {}: no reply from the rendezvous by the deadline",
                agent.actor_addr().proc_addr()
            )
        );
    }

    #[test]
    fn test_host_mesh_ref_canonicalizes_alias_to_dial_addr() {
        let dial_to = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let alias = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600@tcp://0.0.0.0:26600").unwrap();

        let mesh = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("alias").unwrap()),
            vec![ProcAddr::instance(alias, SERVICE_PROC_NAME)],
        );

        assert_eq!(mesh.host_addrs(), vec![dial_to.clone()]);
        assert_eq!(
            ndslice::view::Ranked::get(&mesh, 0)
                .expect("host rank should exist")
                .actor_addr()
                .proc_addr()
                .addr(),
            &dial_to
        );
    }

    #[test]
    fn test_host_mesh_ref_serialization_preserves_service_proc_identity() {
        let dial_addr = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let service_proc_id: ProcId = "service<2>".parse().unwrap();
        let agent = host_agent_ref(ProcAddr::new(
            service_proc_id.clone(),
            dial_addr.clone().into(),
        ));
        let mesh = HostMeshRef::from_host_agents(
            HostMeshId::singleton(Label::new("explicit-service").unwrap()),
            vec![agent],
        )
        .unwrap();

        let serialized = serde_json::to_string(&mesh).unwrap();
        let round_trip: HostMeshRef = serde_json::from_str(&serialized).unwrap();
        let round_trip_agent = ndslice::view::Ranked::get(&round_trip, 0).unwrap();

        assert_eq!(
            round_trip_agent.actor_addr().proc_addr().id(),
            &service_proc_id
        );
        assert_eq!(round_trip_agent.actor_addr().proc_addr().addr(), &dial_addr);
    }

    #[test]
    fn test_host_mesh_ref_from_host_agent_preserves_identity_and_location() {
        let dial_addr = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let service_proc_id: ProcId = "service<2>".parse().unwrap();
        let via_uid = ProcId::instance(Label::strip("client-gateway"))
            .uid()
            .clone();
        let service_location = hyperactor::Location::from(dial_addr.clone()).with_via(via_uid);
        let agent = host_agent_ref(ProcAddr::new(
            service_proc_id.clone(),
            service_location.clone(),
        ));

        let mesh = HostMeshRef::from_host_agent(
            HostMeshId::singleton(Label::new("explicit-service").unwrap()),
            agent,
        )
        .unwrap();
        let round_trip_agent = ndslice::view::Ranked::get(&mesh, 0).unwrap();

        assert_eq!(
            round_trip_agent.actor_addr().proc_addr().id(),
            &service_proc_id
        );
        assert_eq!(
            round_trip_agent.actor_addr().proc_addr().location(),
            &service_location
        );
    }

    #[test]
    fn test_proc_rank_maps_to_originating_host_agent() {
        let dial_addr = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let service_proc_ids = [
            "service<2>".parse::<ProcId>().unwrap(),
            "service<3>".parse::<ProcId>().unwrap(),
        ];
        let agents = service_proc_ids
            .iter()
            .cloned()
            .map(|proc_id| host_agent_ref(ProcAddr::new(proc_id, dial_addr.clone().into())))
            .collect();
        let hosts = HostMeshRef::from_host_agents(
            HostMeshId::singleton(Label::new("hosts").unwrap()),
            agents,
        )
        .unwrap();
        let proc_region: Region = extent!(hosts = 2, gpus = 2).into();
        let sliced = proc_region.range("gpus", 1..2).unwrap();

        let owners = sliced
            .slice()
            .iter()
            .map(|create_rank| {
                hosts
                    .host_agent_for_proc_rank(&sliced, create_rank)
                    .actor_addr()
                    .proc_addr()
                    .id()
                    .clone()
            })
            .collect::<Vec<_>>();

        assert_eq!(owners, service_proc_ids);
    }

    #[test]
    fn test_host_mesh_ref_string_preserves_service_proc_identity() {
        let dial_addr = ChannelAddr::from_zmq_url("tcp://127.0.0.1:26600").unwrap();
        let service_proc_ids = vec![
            "service<2>".parse::<ProcId>().unwrap(),
            "service<3>".parse::<ProcId>().unwrap(),
        ];
        let agents = service_proc_ids
            .iter()
            .cloned()
            .map(|proc_id| host_agent_ref(ProcAddr::new(proc_id, dial_addr.clone().into())))
            .collect();
        let mesh = HostMeshRef::from_host_agents(
            HostMeshId::singleton(Label::new("explicit-services").unwrap()),
            agents,
        )
        .unwrap();

        let round_trip: HostMeshRef = mesh.to_string().parse().unwrap();
        let round_trip_proc_ids = round_trip
            .host_agent_mesh
            .values()
            .map(|agent| agent.actor_addr().proc_addr().id().clone())
            .collect::<Vec<_>>();

        assert_eq!(round_trip_proc_ids, service_proc_ids);
        assert_eq!(round_trip.host_addrs(), vec![dial_addr.clone(), dial_addr]);
    }

    #[test]
    fn test_host_mesh_ref_string_parses_unix_abstract_addresses() {
        let dial_addr: ChannelAddr = "unix:@host-agent".parse().unwrap();
        let service_proc_id: ProcId = "service<2>".parse().unwrap();
        let first_service_proc_id = ProcId::instance(Label::strip(SERVICE_PROC_NAME));
        let agents = vec![
            host_agent_ref(ProcAddr::new(
                first_service_proc_id.clone(),
                dial_addr.clone().into(),
            )),
            host_agent_ref(ProcAddr::new(
                service_proc_id.clone(),
                dial_addr.clone().into(),
            )),
        ];
        let mesh = HostMeshRef::from_host_agents(
            HostMeshId::singleton(Label::new("unix-services").unwrap()),
            agents,
        )
        .unwrap();

        let round_trip: HostMeshRef = mesh.to_string().parse().unwrap();
        let round_trip_proc_ids = round_trip
            .host_agent_mesh
            .values()
            .map(|agent| agent.actor_addr().proc_addr().id().clone())
            .collect::<Vec<_>>();

        assert_eq!(
            round_trip_proc_ids,
            vec![first_service_proc_id, service_proc_id,]
        );
        assert_eq!(round_trip.host_addrs(), vec![dial_addr.clone(), dial_addr]);
    }

    #[tokio::test]
    async fn test_spawn_admin_bind_failure_is_retryable() {
        let occupied = tokio::net::TcpListener::bind("[::]:0").await.unwrap();
        let addr = occupied.local_addr().unwrap();
        let caller_proc = Proc::direct(ChannelTransport::Unix.any(), "caller".to_string()).unwrap();
        let _supervision = ProcSupervisionCoordinator::set(&caller_proc).await.unwrap();
        let caller = caller_proc.client("caller");
        let mesh = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("hosts").unwrap()),
            vec![ProcAddr::instance(
                ChannelTransport::Unix.any(),
                SERVICE_PROC_NAME,
            )],
        );

        let error = tokio::time::timeout(
            Duration::from_secs(10),
            spawn_admin([&mesh], &caller, Some(addr), None),
        )
        .await
        .expect("bind failure must not hang")
        .unwrap_err()
        .to_string();
        assert!(
            error.contains(&format!("cannot bind {addr}")) && error.contains("in use"),
            "unexpected error: {error}"
        );
        assert_eq!(caller_proc.failed_actor_count(), 0);

        drop(occupied);
        spawn_admin([&mesh], &caller, Some(addr), None)
            .await
            .expect("retry after the address is freed must succeed");
    }

    #[tokio::test]
    async fn test_sa1_empty_mesh_set_rejected() {
        let instance = testing::instance();
        let result = spawn_admin(std::iter::empty::<&HostMeshRef>(), instance, None, None).await;
        let err = result.unwrap_err().to_string();
        assert!(err.contains("SA-1"), "expected SA-1 error, got: {err}");
    }

    #[tokio::test]
    async fn test_sa2_empty_hosts_rejected() {
        let instance = testing::instance();
        let mesh =
            HostMeshRef::from_hosts(HostMeshId::singleton(Label::new("empty").unwrap()), vec![]);
        let result = spawn_admin([&mesh], instance, None, None).await;
        let err = result.unwrap_err().to_string();
        assert!(err.contains("SA-2"), "expected SA-2 error, got: {err}");
    }

    /// SA-3: `HostSet::insert` is idempotent — inserting the same
    /// host identity twice does not add a duplicate entry, and first-seen
    /// order is preserved. This is a structural property of `HostSet`,
    /// not an invariant on `aggregate_hosts` control flow.
    #[test]
    fn test_sa3_host_set_insert_idempotent() {
        let addr_a = ProcAddr::instance("tcp:127.0.0.1:2001".parse().unwrap(), SERVICE_PROC_NAME);
        let addr_b = ProcAddr::instance("tcp:127.0.0.1:2002".parse().unwrap(), SERVICE_PROC_NAME);

        let ref_a = host_agent_ref(addr_a.clone());
        let ref_b = host_agent_ref(addr_b.clone());

        let mut set = HostSet::new();
        set.insert(addr_a.addr().to_string(), ref_a.clone());
        set.insert(addr_b.addr().to_string(), ref_b.clone());
        let ipv6_addr = ProcAddr::new(
            addr_a.id().clone(),
            "tcp:[::1]:2001".parse::<ChannelAddr>().unwrap().into(),
        );
        set.insert(ipv6_addr.addr().to_string(), host_agent_ref(ipv6_addr));

        let result = set.into_vec();
        assert_eq!(
            result.len(),
            2,
            "SA-3: duplicate host identity must not add entry"
        );
        assert_eq!(result[0].1, ref_a);
        assert_eq!(
            result[0].0,
            addr_a.addr().to_string(),
            "SA-3: first-seen order preserved"
        );
        assert_eq!(
            result[1].0,
            addr_b.addr().to_string(),
            "SA-3: first-seen order preserved"
        );
    }

    #[test]
    fn test_sa3_aggregate_hosts_dedup() {
        let addr_a = ProcAddr::instance("tcp:127.0.0.1:1001".parse().unwrap(), SERVICE_PROC_NAME);
        let addr_b = ProcAddr::instance("tcp:127.0.0.1:1002".parse().unwrap(), SERVICE_PROC_NAME);
        let addr_c = ProcAddr::instance("tcp:127.0.0.1:1003".parse().unwrap(), SERVICE_PROC_NAME);

        // mesh_a: hosts a, b
        let mesh_a = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("mesh-a").unwrap()),
            vec![addr_a.clone(), addr_b.clone()],
        );
        // mesh_b: hosts b, c  (b overlaps with mesh_a)
        let mesh_b = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("mesh-b").unwrap()),
            vec![addr_b.clone(), addr_c.clone()],
        );

        let result = aggregate_hosts(&[&mesh_a, &mesh_b], None);

        // 3 unique hosts: a, b, c — b is deduplicated.
        assert_eq!(result.len(), 3, "expected 3 hosts, got {:?}", result);

        // First-seen order: a (mesh_a[0]), b (mesh_a[1]), c (mesh_b[1]).
        let addrs: Vec<String> = result.iter().map(|(a, _)| a.clone()).collect();
        assert_eq!(addrs[0], addr_a.addr().to_string());
        assert_eq!(addrs[1], addr_b.addr().to_string());
        assert_eq!(addrs[2], addr_c.addr().to_string());
    }

    /// SA-6 / CH-1: client host entries are deduplicated against the
    /// already-aggregated mesh host set.
    #[test]
    fn test_sa6_ch1_client_host_dedup() {
        let addr_a = ProcAddr::instance("tcp:127.0.0.1:1001".parse().unwrap(), SERVICE_PROC_NAME);
        let addr_b = ProcAddr::instance("tcp:127.0.0.1:1002".parse().unwrap(), SERVICE_PROC_NAME);

        let mesh = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("mesh").unwrap()),
            vec![addr_a.clone(), addr_b.clone()],
        );

        // Client host entry overlaps with addr_a.
        let client_ref = host_agent_ref(addr_a.clone());
        let client_entries = vec![("client_addr".to_string(), client_ref)];

        let result = aggregate_hosts(&[&mesh], Some(client_entries));

        // addr_a already in mesh — client entry is deduplicated.
        assert_eq!(result.len(), 2, "expected 2 hosts, got {:?}", result);
        let addrs: Vec<String> = result.iter().map(|(a, _)| a.clone()).collect();
        assert_eq!(addrs[0], addr_a.addr().to_string());
        assert_eq!(addrs[1], addr_b.addr().to_string());
    }
}
