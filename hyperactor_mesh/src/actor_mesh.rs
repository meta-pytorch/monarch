/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! ## Actor mesh invariants (AM-*)
//!
//! - **AM-1 (dense refs):** Every `ActorMeshRef` has exactly one actor ref per
//!   rank in its `Region`. Managed refs materialize those refs from their cast
//!   domain, while data refs store them in a `ValueMesh`.
//! - **AM-2 (slice materialization):** `RankedSliceable::sliced` has no
//!   caller context, so it carries only a raw cast-domain descriptor. The first
//!   cast through that ref materializes the descriptor with the caller context
//!   before sending the cast message, sequencing setup and delivery on the same
//!   sender stream.
//! - **AM-3 (explicit direct monitoring):** Each call to
//!   `ActorMeshRef::monitor` creates an independent direct actor monitor. The
//!   managed variant separately retains its legacy controller supervision.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::OnceLock as OnceCell;
use std::time::Duration;

use futures::StreamExt as _;
use futures::TryStreamExt as _;
use futures::stream;
use hyperactor::ActorAddr;
use hyperactor::ActorLocal;
use hyperactor::ActorRef;
use hyperactor::AnyActorHandle;
use hyperactor::Endpoint as _;
use hyperactor::PortRef;
use hyperactor::ProcAddr;
use hyperactor::RemoteEndpoint as _;
use hyperactor::RemoteHandles;
use hyperactor::RemoteMessage;
use hyperactor::RemoteSpawn;
use hyperactor::StatusMessage;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::Referable;
use hyperactor::context;
use hyperactor::mailbox::PortReceiver;
use hyperactor::mailbox::headers::TELEMETRY_CORRELATION_ID;
use hyperactor::monitor::MonitorFailure;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor_cast::TilingPolicy;
use hyperactor_cast::cast_actor::CastActor;
use hyperactor_cast::cast_actor::CastDestination;
use hyperactor_cast::cast_actor::CastDomainId;
use hyperactor_cast::cast_actor::CastDomainRef;
use hyperactor_cast::cast_actor::CastNode;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::Flattrs;
use hyperactor_config::attrs::declare_attrs;
use hyperactor_remote::ActorSpawnerEndpoint as _;
use hyperactor_remote::SerializedParams;
use hyperactor_remote::actor_spawner::SpawnActor;
use ndslice::ViewExt as _;
use ndslice::view;
use ndslice::view::Ranked;
use ndslice::view::Region;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use tokio::sync::watch;

use crate::Error;
use crate::ProcMeshRef;
use crate::ValueMesh;
use crate::casting;
use crate::casting::CAST_POINT;
use crate::config::MAX_CAST_FANOUT;
use crate::host_mesh::GET_PROC_STATE_MAX_IDLE;
use crate::host_mesh::mesh_to_rankedvalues_with_default;
use crate::mesh_controller::ActorMeshController;
use crate::mesh_controller::SUPERVISION_POLL_FREQUENCY;
use crate::mesh_controller::Subscribe;
use crate::mesh_controller::Unsubscribe;
use crate::mesh_id::ActorMeshId;
use crate::mesh_id::ProcMeshId;
use crate::monitor::MeshMonitor;
use crate::monitor::SharedMeshMonitor;
use crate::monitor::monitored_actors;
use crate::proc_mesh::GET_ACTOR_STATE_MAX_IDLE;
use crate::proc_mesh::data_mesh_supervision;
use crate::proc_mesh::telemetry_actor_mesh_id;
use crate::proc_mesh::telemetry_data_actor_mesh_id;
use crate::resource;
use crate::supervision::MeshFailure;
use crate::supervision::Unhealthy;

declare_attrs! {
    /// Liveness watchdog for the supervision stream. If no
    /// supervision message (healthy or unhealthy) is observed within
    /// this duration, the controller is assumed to be unreachable and
    /// the mesh is treated as unhealthy. This timeout is about
    /// detecting silence, not slow messages.
    /// This value must be > poll frequency + get actor state timeout + get proc state timeout
    /// or else it is possible to declare the controller dead before it could
    /// feasibly have received a healthy reply.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_SUPERVISION_WATCHDOG_TIMEOUT".to_string()),
        Some("supervision_watchdog_timeout".to_string()),
    ))
    pub attr SUPERVISION_WATCHDOG_TIMEOUT: Duration = Duration::from_mins(2);
}

/// An ActorMesh is a collection of ranked A-typed actors: the lifecycle owner
/// over an [`ActorMeshRef`], which is the cast/address surface.
///
/// The mesh may be *managed* — backed by an `ActorMeshController` — or
/// *data-only* — a [`DataActorMesh`] spawned through actor spawners. Both
/// variants own their actors and can stop them. Monitoring works through the
/// mesh's members in either case.
///
/// Bound note: `A: Referable` because the mesh stores/returns `ActorRef<A>`,
/// which is only defined for `A: Referable`.
#[derive(Debug)]
pub struct ActorMesh<A: Referable> {
    /// The cast/address surface, either controller-backed (`Managed`) or
    /// detached (`Data`).
    current_ref: ActorMeshRef<A>,
    lifecycle: ActorMeshLifecycle<A>,
    /// The controller a managed mesh's [`ActorMesh::stop`] sent `Stop` to,
    /// kept so [`ActorMesh::wait_for_terminal`] can read the outcome.
    stopping_controller: Option<ActorRef<ActorMeshController<A>>>,
}

/// The local lifecycle handle for one spawner-backed rank.
pub(crate) type ActorMeshStopHandle = AnyActorHandle;

#[derive(Debug)]
enum ActorMeshLifecycle<A: Referable> {
    Managed,
    Data(DataActorMesh<A>),
}

impl<A: Referable> Clone for ActorMeshLifecycle<A> {
    fn clone(&self) -> Self {
        match self {
            Self::Managed => Self::Managed,
            Self::Data(data) => Self::Data(data.clone()),
        }
    }
}

/// An owned data-only actor mesh: a [`DataActorMeshRef`] together with each
/// rank's local supervisor handle.
///
/// The mesh is spawned through actor spawners (see
/// [`DataActorMeshRef::spawn`]) and has no controller. It is usable as soon as
/// it is constructed: each proc queues messages for its actor until the actor
/// starts. Clones share the stop fence, so [`DataActorMesh::stop`] is one-shot
/// across owner clones.
pub struct DataActorMesh<A: Referable> {
    current_ref: DataActorMeshRef<A>,
    stop_handles: Vec<ActorMeshStopHandle>,
    stop_requested: Arc<OnceCell<()>>,
    /// Set once every rank has started; see [`DataActorMesh::wait_started`].
    started: Arc<OnceCell<()>>,
}

/// The data-only variant of [`ActorMeshRef`]: a cheap, detached cast/address
/// surface built directly from actor refs.
///
/// Membership is a [`Region`] paired with exactly one actor ref per rank. The
/// mesh is identified by the [`ActorMeshId`] it was constructed with, which
/// slices and serialized copies keep. It has no remote supervision stream; a
/// caller monitors it on demand via [`ActorMeshRef::monitor`]. Multi-member
/// casting uses a bounded-fanout cast domain.
pub struct DataActorMeshRef<A: Referable> {
    id: ActorMeshId,
    members: Arc<ValueMesh<ActorRef<A>>>,
    cast_domain: Arc<ActorMeshCastDomain>,
    display_name: Option<Arc<DataMeshDisplayName>>,
    /// One monitor per caller, shared by the original ref, its copies, and its
    /// slices. Use `shared_monitor` to observe this ref's region.
    monitor: Arc<SharedMeshMonitor>,
}

/// Names a spawned data mesh's actors in supervision events synthesized on
/// the owner's side, as a managed mesh's controller does: by the supervision
/// display name and each actor's point in the region it was spawned over.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct DataMeshDisplayName {
    base: String,
    region: Region,
}

impl DataMeshDisplayName {
    /// Name the actors spawned over `region` by `base`.
    pub(crate) fn new(base: String, region: Region) -> Self {
        Self { base, region }
    }

    /// The display name of the actor spawned at `point`.
    pub(crate) fn at_point(&self, point: &view::Point) -> String {
        crate::actor_display_name(&self.base, point)
    }

    /// The display name of the actor at `base_rank` in the base of the spawn
    /// region.
    pub(crate) fn at_base_rank(&self, base_rank: usize) -> String {
        let point = self
            .region
            .point_of_base_rank(base_rank)
            .expect("data mesh members must lie in the region they were spawned over");
        self.at_point(&point)
    }
}

impl<A: Referable> fmt::Debug for DataActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataActorMeshRef")
            .field("id", &self.id)
            .field("members", &self.members)
            .field("cast_domain", &self.cast_domain)
            .finish_non_exhaustive()
    }
}

// `A: Referable` for the same reason as the struct: the mesh holds `ActorRef<A>`.
impl<A: Referable> ActorMesh<A> {
    pub(crate) fn new(
        proc_mesh: ProcMeshRef,
        id: ActorMeshId,
        controller: Option<ActorRef<ActorMeshController<A>>>,
        members: Arc<ValueMesh<ActorAddr>>,
    ) -> Self {
        let region = proc_mesh.region().clone();
        let current_ref = ActorMeshRef::new_managed(
            id.clone(),
            Some(proc_mesh.id().clone()),
            region,
            controller.clone(),
            members,
        );

        Self {
            current_ref,
            lifecycle: ActorMeshLifecycle::Managed,
            stopping_controller: None,
        }
    }

    pub(crate) fn set_controller(&mut self, controller: Option<ActorRef<ActorMeshController<A>>>) {
        self.current_ref
            .as_managed_mut()
            .expect("data actor meshes do not use a controller")
            .set_controller(controller);
    }

    /// Send a stop to every actor on this mesh without waiting for the actors
    /// to terminate; use [`ActorMesh::wait_for_terminal`] to wait.
    ///
    /// A managed mesh posts `Stop` to its controller, which stops the actors
    /// and records their final statuses. A data mesh signals each rank's local
    /// supervisor proxy, which forwards the stop and exits; a rank whose proxy
    /// has already exited, for example because its actor failed, is skipped.
    /// Either way the mesh is no longer usable once this returns. The shared
    /// stop fence makes a data mesh stop one-shot across owner clones.
    pub fn stop(&mut self, cx: &impl context::Actor, reason: String) -> crate::Result<()> {
        if let ActorMeshLifecycle::Data(data) = &mut self.lifecycle {
            data.stop(reason);
            return Ok(());
        }
        // Remove the controller so all future meshes
        // created from this one (such as slices) know they are already stopped.
        // Refs and slices on other machines will still be able to query the
        // controller and will be sent a notification about this stop by the controller
        // itself.
        let (controller, id) = {
            let managed = self
                .current_ref
                .as_managed_mut()
                .expect("managed actor mesh has a managed ref");
            (
                managed.take_controller(),
                managed.id().resource_id().clone(),
            )
        };
        let Some(controller) = controller else {
            return Ok(());
        };
        controller.post(cx, resource::Stop { id, reason });
        // Taking the controller is one-way: no later call through this handle
        // can retry the stop. Record it now so the mesh reads as stopped even
        // if the caller never waits; `wait_for_terminal` overwrites this if it
        // cannot confirm the stop.
        self.current_ref
            .record_stopped(cx, ActorStatus::Stopped("mesh stopped".to_string()));
        self.stopping_controller = Some(controller);
        Ok(())
    }

    /// Wait for every actor to terminate after this handle's
    /// [`ActorMesh::stop`].
    ///
    /// A managed mesh asks the controller for the statuses its stop recorded,
    /// and returns once every rank is stopped, failed, or timed out
    /// (`ACTOR_SPAWN_MAX_IDLE` without progress); it returns an error if a
    /// rank never began stopping. A data mesh waits for each rank's terminal
    /// status (stopped, failed, or no longer present); a rank whose status
    /// cannot be confirmed, because its status request timed out, is logged
    /// and treated as stopped. A managed mesh whose `stop` was not called on
    /// this handle returns immediately.
    pub async fn wait_for_terminal(&self, cx: &impl context::Actor) -> crate::Result<()> {
        if let Some(controller) = &self.stopping_controller {
            let result = self.wait_for_controller_stop(cx, controller).await;
            if let Err(error) = &result {
                self.current_ref.record_stopped(
                    cx,
                    ActorStatus::Stopped(format!("mesh stop failed: {error}")),
                );
            }
            return result;
        }
        match &self.lifecycle {
            ActorMeshLifecycle::Managed => Ok(()),
            ActorMeshLifecycle::Data(data) => {
                data.wait_for_terminal(cx).await;
                Ok(())
            }
        }
    }

    async fn wait_for_controller_stop(
        &self,
        cx: &impl context::Actor,
        controller: &ActorRef<ActorMeshController<A>>,
    ) -> crate::Result<()> {
        let managed = self
            .current_ref
            .as_managed()
            .expect("managed actor mesh has a managed ref");
        let id = managed.id().resource_id().clone();
        let num_ranks = managed.region().num_ranks();
        // The controller processes messages serially, and its `Stop` handler
        // awaits the underlying ProcAgent wait, which sends its own
        // `WaitRankStatus` to the ProcAgents and blocks up to
        // `ACTOR_SPAWN_MAX_IDLE` for the actors to reach `Stopped`. By the
        // time the controller gets to this `GetState`, its
        // `health_state.statuses` already reflects the outcome (Stopping,
        // Stopped, Failed, or Timeout on abort-budget exhaustion). We just
        // need to serialize behind the Stop handler and read the result.
        let (port, mut rx) = cx.mailbox().open_port();
        controller.post(
            cx,
            resource::GetState::<resource::mesh::State<()>> {
                id,
                reply: port.bind(),
            },
        );
        let statuses = rx.recv().await?;
        let Some(state) = &statuses.state else {
            return Err(Error::Other(anyhow::anyhow!(
                "non-existent state in GetState reply from controller: {}",
                controller.actor_addr()
            )));
        };
        // `is_terminating` accepts Stopping, Stopped, Failed, and Timeout.
        // The controller's Stop handler has already awaited (or timed out)
        // the underlying ProcAgent wait, so any rank still in Running here
        // means the controller never processed the stop for that rank — a
        // genuine error.
        if state.statuses.values().all(|s| s.is_terminating()) {
            return Ok(());
        }
        let legacy = mesh_to_rankedvalues_with_default(
            &state.statuses,
            resource::Status::NotExist,
            resource::Status::is_not_exist,
            num_ranks,
        );
        Err(Error::ActorStopError { statuses: legacy })
    }

    /// Wait until every rank's actor has started. A managed mesh has started
    /// once its spawn returns; see [`DataActorMesh::wait_started`] for data
    /// meshes.
    pub async fn wait_started(&self, cx: &impl context::Actor) -> crate::Result<()> {
        match &self.lifecycle {
            ActorMeshLifecycle::Managed => Ok(()),
            ActorMeshLifecycle::Data(data) => data.wait_started(cx).await,
        }
    }
}

impl<A: Referable> From<DataActorMesh<A>> for ActorMesh<A> {
    fn from(data: DataActorMesh<A>) -> Self {
        Self {
            current_ref: ActorMeshRef::Data(data.current_ref.clone()),
            lifecycle: ActorMeshLifecycle::Data(data),
            stopping_controller: None,
        }
    }
}

impl<A: Referable> DataActorMesh<A> {
    /// Create an owned data mesh from actor refs and their lifecycle handles.
    /// If the mesh cannot be constructed, every handle receives a best-effort
    /// stop.
    pub(crate) fn try_new(
        id: ActorMeshId,
        region: Region,
        members: Vec<ActorRef<A>>,
        stop_handles: Vec<ActorMeshStopHandle>,
        display_name: DataMeshDisplayName,
    ) -> crate::Result<Self> {
        assert!(!stop_handles.is_empty(), "data actor mesh must own actors");
        assert_eq!(
            stop_handles.len(),
            members.len(),
            "data actor mesh must own one lifecycle handle per member"
        );
        let current_ref = DataActorMeshRef::try_new(id, region, members)
            .map(|data| data.with_display_name(display_name))
            .inspect_err(|_| stop_actor_handles(&stop_handles, "data mesh construction failed"))?;
        Ok(Self {
            current_ref,
            stop_handles,
            stop_requested: Arc::new(OnceCell::new()),
            started: Arc::new(OnceCell::new()),
        })
    }

    /// Signal each rank's local supervisor proxy to stop its actor, without
    /// waiting for the actors to terminate; use
    /// [`DataActorMesh::wait_for_terminal`] to wait.
    ///
    /// A rank whose proxy has already exited, for example because its actor
    /// failed, is skipped. The mesh is no longer usable once this returns. The
    /// shared stop fence makes this one-shot across owner clones.
    pub fn stop(&mut self, reason: String) {
        if self.stop_requested.set(()).is_err() {
            return;
        }
        let stop_handles = std::mem::take(&mut self.stop_handles);
        assert!(
            !stop_handles.is_empty(),
            "live data actor mesh must own actors"
        );
        stop_actor_handles(&stop_handles, &reason);
    }

    /// Wait for each rank's actor to reach a terminal status (stopped, failed,
    /// or no longer present). A rank whose status cannot be confirmed, because
    /// its status request timed out, is logged and treated as stopped.
    pub async fn wait_for_terminal(&self, cx: &impl context::Actor) {
        let monitor = self.current_ref.shared_monitor(cx);
        let _activation = monitor.activate(cx);
        for outcome in monitor.wait_all_terminal().await {
            if !matches!(
                outcome,
                MonitorFailure::ActorStopped { .. }
                    | MonitorFailure::ActorFailed { .. }
                    | MonitorFailure::ActorGone { .. }
            ) {
                tracing::warn!(actor_mesh = %self.current_ref.id(), %outcome, "could not confirm that an actor stopped");
            }
        }
    }

    /// Wait until every rank's actor has started, meaning its status is past
    /// [`ActorStatus::Initializing`]. This does not mean the actor has handled
    /// its first message, such as a Python actor's `__init__`.
    ///
    /// Each rank's proc is asked for the actor's status until it starts. The
    /// wait fails if the actor, or the local supervisor proxy for its rank,
    /// reaches a terminal status first, or if stop was requested before startup
    /// was confirmed. Once startup is confirmed, later calls return immediately.
    pub async fn wait_started(&self, cx: &impl context::Actor) -> crate::Result<()> {
        if self.started.get().is_some() {
            return Ok(());
        }
        if self.stop_requested.get().is_some() {
            return Err(Error::ActorSpawnError {
                statuses: (
                    0..self.current_ref.region().num_ranks(),
                    resource::Status::Stopping,
                )
                    .into(),
            });
        }
        let waits: Vec<_> = self
            .stop_handles
            .iter()
            .enumerate()
            .map(|(rank, proxy)| {
                let actor = self
                    .current_ref
                    .get(rank)
                    .expect("data actor mesh has one member per lifecycle handle")
                    .actor_addr()
                    .clone();
                async move {
                    wait_rank_started(cx, &actor, proxy)
                        .await
                        .map_err(|status| Error::ActorSpawnError {
                            statuses: (rank, status).into(),
                        })
                }
            })
            .collect();
        let num_waits = waits.len().max(1);
        stream::iter(waits)
            .buffer_unordered(num_waits)
            .try_collect::<Vec<()>>()
            .await?;
        let _ = self.started.set(());
        Ok(())
    }

    /// Return a ref to this mesh as an [`ActorMeshRef`].
    pub fn actor_mesh_ref(&self) -> ActorMeshRef<A> {
        ActorMeshRef::Data(self.current_ref.clone())
    }
}

fn stop_actor_handles(handles: &[ActorMeshStopHandle], reason: &str) {
    for handle in handles {
        let _ = handle.stop(reason);
    }
}

impl<A: Referable> fmt::Debug for DataActorMesh<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataActorMesh")
            .field("current_ref", &self.current_ref)
            .finish_non_exhaustive()
    }
}

impl<A: Referable> fmt::Display for DataActorMesh<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.current_ref)
    }
}

impl<A: Referable> Deref for DataActorMesh<A> {
    type Target = DataActorMeshRef<A>;

    fn deref(&self) -> &Self::Target {
        &self.current_ref
    }
}

impl<A: Referable> Clone for DataActorMesh<A> {
    fn clone(&self) -> Self {
        Self {
            current_ref: self.current_ref.clone(),
            stop_handles: self.stop_handles.clone(),
            stop_requested: Arc::clone(&self.stop_requested),
            started: Arc::clone(&self.started),
        }
    }
}

impl<A: Referable> Drop for DataActorMesh<A> {
    fn drop(&mut self) {
        tracing::info!(
            name = "ActorMeshStatus",
            actor_name = %self.current_ref.id(),
            status = "Dropped",
        );
    }
}

/// Wait until `actor` has started, or return the status that ended the wait.
async fn wait_rank_started(
    cx: &impl context::Actor,
    actor: &ActorAddr,
    proxy: &ActorMeshStopHandle,
) -> Result<(), resource::Status> {
    fn proxy_failure(
        status: Result<watch::Ref<'_, ActorStatus>, watch::error::RecvError>,
    ) -> resource::Status {
        match status {
            Ok(status) => resource::Status::Failed(format!("supervisor proxy: {}", *status)),
            Err(_) => resource::Status::Failed("supervisor proxy gone".to_string()),
        }
    }

    let mut proxy_status = proxy.status();
    let mut delay = Duration::from_millis(10);
    loop {
        let (reply, receiver) = cx.mailbox().open_once_port::<Option<ActorStatus>>();
        let mut reply_ref = reply.bind();
        reply_ref.return_undeliverable(false);
        let mut status_port = actor.status_port();
        status_port.return_undeliverable(false);
        status_port.post(
            cx,
            StatusMessage::GetStatus {
                reply: reply_ref,
                delivery: None,
            },
        );
        let status = tokio::select! {
            status = receiver.recv() => status.ok().flatten(),
            status = proxy_status.wait_for(ActorStatus::is_terminal) => {
                return Err(proxy_failure(status));
            }
        };
        match status {
            // The actor has not been created yet, or is still in `Actor::init`.
            None
            | Some(ActorStatus::Unknown | ActorStatus::Created | ActorStatus::Initializing) => {}
            Some(
                status @ (ActorStatus::Stopping(_)
                | ActorStatus::Stopped(_)
                | ActorStatus::Failed(_)),
            ) => {
                return Err(resource::Status::Failed(status.to_string()));
            }
            Some(_) => return Ok(()),
        }
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            status = proxy_status.wait_for(ActorStatus::is_terminal) => {
                return Err(proxy_failure(status));
            }
        }
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

declare_attrs! {
    /// The id of the actor mesh an actor was spawned into. Data meshes label
    /// their members' supervision events with it, so the owner can name the
    /// failed mesh.
    pub attr ACTOR_MESH_ID: ActorMeshId;
}

impl<A: Referable> fmt::Display for ActorMesh<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.current_ref)
    }
}

impl<A: Referable> Deref for ActorMesh<A> {
    type Target = ActorMeshRef<A>;

    fn deref(&self) -> &Self::Target {
        &self.current_ref
    }
}

/// Manual implementation of Clone because `A` doesn't need to implement Clone
/// but we still want to be able to clone the ActorMesh.
impl<A: Referable> Clone for ActorMesh<A> {
    fn clone(&self) -> Self {
        Self {
            current_ref: self.current_ref.clone(),
            lifecycle: self.lifecycle.clone(),
            stopping_controller: self.stopping_controller.clone(),
        }
    }
}

impl<A: Referable> Drop for ActorMesh<A> {
    fn drop(&mut self) {
        // A data mesh logs its own drop.
        if matches!(self.lifecycle, ActorMeshLifecycle::Data(_)) {
            return;
        }
        tracing::info!(
            name = "ActorMeshStatus",
            actor_name = %self.id(),
            status = "Dropped",
        );
    }
}

impl<A: Referable> DataActorMeshRef<A> {
    fn new_unchecked(id: ActorMeshId, members: ValueMesh<ActorRef<A>>) -> Self {
        let cast_domain = ActorMeshCastDomain::derived(
            Self::cast_destinations(&members),
            default_cast_tiling_policy(),
        );
        Self::with_cast_domain(id, members, cast_domain, None)
    }

    fn with_cast_domain_config(
        id: ActorMeshId,
        members: ValueMesh<ActorRef<A>>,
        cast_domain_id: CastDomainId,
        tiling_policy: TilingPolicy,
        display_name: Option<Arc<DataMeshDisplayName>>,
    ) -> Self {
        let cast_domain = ActorMeshCastDomain::with_config(
            cast_domain_id,
            Self::cast_destinations(&members),
            tiling_policy,
        );
        Self::with_cast_domain(id, members, cast_domain, display_name)
    }

    fn with_cast_domain(
        id: ActorMeshId,
        members: ValueMesh<ActorRef<A>>,
        cast_domain: ActorMeshCastDomain,
        display_name: Option<Arc<DataMeshDisplayName>>,
    ) -> Self {
        let members = Arc::new(members);
        Self {
            id,
            monitor: Arc::new(SharedMeshMonitor::new(members.region().clone())),
            members,
            cast_domain: Arc::new(cast_domain),
            display_name,
        }
    }

    fn cast_destinations(members: &ValueMesh<ActorRef<A>>) -> Arc<ValueMesh<CastDestination>> {
        let member_addrs = members
            .values()
            .map(|member| member.actor_addr().clone())
            .collect();
        Arc::new(
            CastDestination::mesh(members.region().clone(), member_addrs)
                .expect("actor refs from a dense mesh preserve cardinality"),
        )
    }

    /// Name the actors in supervision events synthesized for this mesh.
    pub(crate) fn with_display_name(mut self, display_name: DataMeshDisplayName) -> Self {
        self.display_name = Some(Arc::new(display_name));
        self
    }

    /// The display name of each member, by rank, when the mesh was spawned with
    /// one.
    fn member_display_names(&self) -> Option<ValueMesh<String>> {
        let display_name = self.display_name.as_ref()?;
        let region = self.region().clone();
        let names = region
            .slice()
            .iter()
            .map(|base_rank| display_name.at_base_rank(base_rank))
            .collect();
        Some(
            ValueMesh::new(region, names)
                .expect("display names collected from a region preserve cardinality"),
        )
    }

    /// Create a data-only actor mesh named `id` from a region and its actor
    /// refs.
    ///
    /// `members` must hold one ref per rank, in region order. The mesh does not
    /// own, stop, or supervise the actors; it is a plain view over the refs.
    pub fn try_new(
        id: ActorMeshId,
        region: Region,
        members: Vec<ActorRef<A>>,
    ) -> crate::Result<Self> {
        Ok(Self::new_unchecked(id, ValueMesh::new(region, members)?))
    }

    /// Return the mesh id.
    pub fn id(&self) -> &ActorMeshId {
        &self.id
    }

    /// Return the dense actor-ref mesh.
    pub fn members(&self) -> &ValueMesh<ActorRef<A>> {
        &self.members
    }

    /// Cast `message` to every member through a bounded-fanout cast domain.
    pub fn cast<M>(&self, cx: &impl context::Actor, message: M) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        self.cast_with_headers(cx, &Flattrs::new(), message)
    }

    /// Cast `message` to every member, merging `caller_headers` into each
    /// envelope.
    pub fn cast_with_headers<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        self.cast_with_return_undeliverable(cx, caller_headers, message, true)
    }

    /// Cast `message` with explicit undeliverable-return behavior.
    pub fn cast_with_return_undeliverable<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        if self.region().num_ranks() == 0 {
            return Ok(());
        }
        let mut headers = caller_headers.clone();
        self.emit_sent_message_telemetry(cx, self.region(), &mut headers);
        headers.set(
            casting::CAST_ORIGINATING_SENDER,
            cx.instance().self_addr().clone(),
        );
        // TODO: Fix cast-domain routing for multiple nonterminal hops on one
        // proc before supporting co-located DataActorMeshRef members (D119701912).
        self.cast_domain
            .cast(cx, headers, message, return_undeliverable)
            .map_err(Error::Other)
    }

    /// Post `message` to one randomly chosen member, merging `caller_headers`
    /// into the envelope.
    pub fn cast_choose_with_headers<M>(
        &self,
        cx: &impl context::Actor,
        mut caller_headers: Flattrs,
        message: M,
    ) where
        A: RemoteHandles<M>,
        M: RemoteMessage,
    {
        let num_ranks = self.region().num_ranks();
        if num_ranks == 0 {
            return;
        }
        self.emit_sent_message_telemetry(
            cx,
            &Region::new(
                Vec::new(),
                ndslice::Slice::new(0, Vec::new(), Vec::new())
                    .expect("zero-dimensional slice is valid"),
            ),
            &mut caller_headers,
        );
        let actor = self
            .get(rand::random::<u64>() as usize % num_ranks)
            .expect("selected rank should exist in dense data mesh");
        actor.post_with_headers(cx, caller_headers, message);
    }

    /// Create a new, independent monitor over every member.
    pub fn monitor(&self, cx: &impl context::Actor) -> MeshMonitor {
        MeshMonitor::spawn_persistent(cx, monitored_actors(self))
            .with_mesh_id(self.id.clone())
            .with_display_names(self.member_display_names())
            .expect("display names must share the monitored region")
    }

    /// Wait for the next failure observed on this mesh by this context's
    /// shared monitor.
    pub async fn next_supervision_event(&self, cx: &impl context::Actor) -> MeshFailure {
        self.shared_monitor(cx)
            .next_supervision_event(cx, &self.id, self.display_name.as_deref())
            .await
    }

    /// Observe this ref's region using the caller's shared monitor.
    fn shared_monitor(&self, cx: &impl context::Actor) -> Arc<MeshMonitor> {
        self.monitor.view(cx, &self.cast_domain)
    }

    /// Record a sent message in telemetry.
    fn emit_sent_message_telemetry(
        &self,
        cx: &impl context::Actor,
        region: &Region,
        headers: &mut Flattrs,
    ) {
        notify_sent_message(
            cx,
            telemetry_data_actor_mesh_id(self.id.uid()),
            region,
            headers,
        );
    }
}

impl DataActorMeshRef<SpawnActor> {
    /// Spawn one actor per spawner rank, all identified by `actor_mesh_id`.
    /// `supervision_display_name` names the actors in supervision events; it
    /// defaults to the mesh id.
    ///
    /// This only schedules a local supervisor per rank that posts a one-way
    /// spawn request; it does not wait for any actor to start. The returned
    /// mesh is usable immediately, because each proc queues messages for its
    /// actor until the actor starts; use [`DataActorMesh::wait_started`] to
    /// wait. If a request cannot be initiated, every supervisor created so far
    /// receives a best-effort stop.
    pub fn spawn<A: RemoteSpawn>(
        &self,
        cx: &impl context::Actor,
        actor_mesh_id: ActorMeshId,
        params: &A::Params,
        supervision_display_name: Option<String>,
    ) -> crate::Result<DataActorMesh<A>>
    where
        A::Params: RemoteMessage,
    {
        let region = self.region().clone();
        if region.num_ranks() == 0 {
            return Err(Error::ConfigurationError(anyhow::anyhow!(
                "cannot spawn an empty actor mesh"
            )));
        }
        let serialized_params = SerializedParams::<A>::new(params)?;
        let (liveness, options) = data_mesh_supervision();
        let display_name = DataMeshDisplayName::new(
            supervision_display_name.unwrap_or_else(|| actor_mesh_id.to_string()),
            region.clone(),
        );

        let mut members = Vec::with_capacity(region.num_ranks());
        let mut stop_handles = Vec::with_capacity(region.num_ranks());
        for (rank, spawner) in self.values().enumerate() {
            let point = region
                .extent()
                .point_of_rank(rank)
                .expect("spawner mesh rank must have a point");
            let mut environment = cx.instance().actor_environment().clone();
            if let Err(error) = environment.set(CAST_POINT, point.clone()) {
                stop_actor_handles(&stop_handles, "data mesh spawn failed");
                return Err(Error::Other(error.into()));
            }
            // The actor's own environment carries its point, but supervision
            // events are raised on the spawner's side, so they need a copy.
            // TODO: unify the actor environment and supervision labels.
            let actor_display_name = display_name.at_point(&point);
            let mut labels = Flattrs::new();
            labels.set(CAST_POINT, point);
            labels.set(ACTOR_MESH_ID, actor_mesh_id.clone());
            let (actor_ref, stop_handle) = match spawner.spawn_uid_with_link_and_ready(
                cx,
                actor_mesh_id.uid().clone(),
                serialized_params.clone(),
                liveness.clone(),
                options.clone(),
                None,
                environment,
                labels,
                Some(actor_display_name),
            ) {
                Ok(spawned) => spawned,
                Err(error) => {
                    stop_actor_handles(&stop_handles, "data mesh spawn failed");
                    return Err(Error::Other(error));
                }
            };
            members.push(actor_ref);
            stop_handles.push(stop_handle.into_any());
        }

        DataActorMesh::try_new(actor_mesh_id, region, members, stop_handles, display_name)
    }

    /// Iterate over the spawners' proc addresses in rank order.
    pub fn proc_addrs(&self) -> impl Iterator<Item = ProcAddr> + '_ {
        self.values()
            .map(|spawner| spawner.actor_addr().proc_addr())
    }
}

/// Record a mesh and its actors with their mesh ranks and display names.
pub(crate) fn notify_mesh_created(
    mesh: hyperactor_telemetry::MeshEvent,
    actors: impl IntoIterator<Item = (usize, ActorAddr, Option<String>)>,
) {
    let mesh_id = mesh.id;
    hyperactor_telemetry::notify_mesh_created(mesh);
    let timestamp = std::time::SystemTime::now();
    for (rank, actor_addr, display_name) in actors {
        hyperactor_telemetry::notify_actor_created(hyperactor_telemetry::ActorEvent {
            id: hyperactor_telemetry::hash_to_u64(actor_addr.id()),
            timestamp,
            mesh_id,
            rank: rank as u64,
            full_name: actor_addr.to_string(),
            display_name,
        });
    }
}

/// Record a message sent to `region` of the telemetry mesh `actor_mesh_id`
/// under the correlation id in `headers`, assigning one if the caller did not.
fn notify_sent_message(
    cx: &impl context::Actor,
    actor_mesh_id: u64,
    region: &Region,
    headers: &mut Flattrs,
) {
    let sender_actor_id = hyperactor_telemetry::hash_to_u64(cx.mailbox().actor_addr().id());
    let id = match headers.get(TELEMETRY_CORRELATION_ID) {
        Some(id) => id,
        None => {
            let id = hyperactor_telemetry::generate_correlation_id(sender_actor_id);
            headers.set(TELEMETRY_CORRELATION_ID, id);
            id
        }
    };
    hyperactor_telemetry::notify_sent_message(hyperactor_telemetry::SentMessageEvent {
        id,
        timestamp: std::time::SystemTime::now(),
        sender_actor_id,
        actor_mesh_id,
        view_json: serde_json::to_string(region).unwrap_or_default(),
        shape_json: {
            let shape: ndslice::Shape = region.into();
            serde_json::to_string(&shape).unwrap_or_default()
        },
    });
}

impl<A: Referable> Clone for DataActorMeshRef<A> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            members: self.members.clone(),
            cast_domain: self.cast_domain.clone(),
            display_name: self.display_name.clone(),
            monitor: Arc::clone(&self.monitor),
        }
    }
}

impl<A: Referable> Serialize for DataActorMeshRef<A> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Actor-local monitors are process state, so serialization omits them.
        // Deserialization creates a fresh slot even when the new ref is used by
        // the same actor as the original ref.
        (
            &self.id,
            self.members.as_ref(),
            &self.cast_domain.id,
            self.cast_domain.tiling_policy,
            &self.display_name,
        )
            .serialize(serializer)
    }
}

impl<'de, A: Referable> Deserialize<'de> for DataActorMeshRef<A> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let (id, members, cast_domain_id, tiling_policy, display_name) =
            Deserialize::deserialize(deserializer)?;
        Ok(Self::with_cast_domain_config(
            id,
            members,
            cast_domain_id,
            tiling_policy,
            display_name,
        ))
    }
}

impl<A: Referable> view::Ranked for DataActorMeshRef<A> {
    type Item = ActorRef<A>;

    fn region(&self) -> &Region {
        self.members.region()
    }

    fn get(&self, rank: usize) -> Option<&Self::Item> {
        self.members.get(rank)
    }
}

impl<A: Referable> view::RankedSliceable for DataActorMeshRef<A> {
    fn sliced(&self, region: Region) -> Self {
        let members = Arc::new(self.members.sliced(region));
        Self {
            id: self.id.clone(),
            cast_domain: Arc::new(ActorMeshCastDomain::derived(
                Self::cast_destinations(&members),
                self.cast_domain.tiling_policy,
            )),
            members,
            display_name: self.display_name.clone(),
            monitor: Arc::clone(&self.monitor),
        }
    }
}

/// A reference to a stable snapshot of an [`ActorMesh`]: the cast and address
/// surface, cheap to clone and to serialize.
///
/// `Managed` is the controller-backed ref, and `Data` is the detached ref. Both
/// variants use cast-tree delivery and expose the same dense [`view::Ranked`]
/// and [`view::RankedSliceable`] surface.
#[derive(typeuri::Named)]
pub enum ActorMeshRef<A: Referable> {
    // Boxed to keep the enum size bounded by the `Data` representation
    // (`clippy::large_enum_variant`).
    Managed(Box<ManagedActorMeshRef<A>>),
    Data(DataActorMeshRef<A>),
}

// Serde representation for `ActorMeshRef`, tagged by variant. Manual (via this
// derived repr) so we do not require `A: Serialize`/`Deserialize`; the field
// types are unconditionally serde. The `Managed` payload is boxed (both to match
// the enum and to avoid `clippy::large_enum_variant`); `Box<T>` preserves the
// managed payload's shape inside the new tagged representation.
#[derive(Serialize, Deserialize)]
#[serde(bound(serialize = "", deserialize = ""))]
enum ActorMeshRefRepr<A: Referable> {
    Managed(
        Box<(
            ActorMeshId,
            Option<ProcMeshId>,
            Option<ActorRef<ActorMeshController<A>>>,
            ActorMeshCastDomain,
        )>,
    ),
    Data(DataActorMeshRef<A>),
}

impl<A: Referable> ActorMeshRef<A> {
    pub(crate) fn new_managed(
        id: ActorMeshId,
        proc_mesh_id: Option<ProcMeshId>,
        region: Region,
        controller: Option<ActorRef<ActorMeshController<A>>>,
        members: Arc<ValueMesh<ActorAddr>>,
    ) -> Self {
        Self::Managed(Box::new(ManagedActorMeshRef::new(
            id,
            proc_mesh_id,
            controller,
            Arc::new(
                CastDestination::mesh(region, members.values().collect())
                    .expect("actor addresses from a value mesh preserve cardinality"),
            ),
        )))
    }

    /// Create a data-only ref named `id` from a region and its actor refs.
    pub fn try_new_data(
        id: ActorMeshId,
        region: Region,
        members: Vec<ActorRef<A>>,
    ) -> crate::Result<Self> {
        Ok(Self::Data(DataActorMeshRef::try_new(id, region, members)?))
    }

    /// Return the legacy dense ref when this is the managed variant.
    pub fn as_managed(&self) -> Option<&ManagedActorMeshRef<A>> {
        match self {
            Self::Managed(managed) => Some(managed),
            Self::Data(_) => None,
        }
    }

    /// Return the legacy dense ref mutably when this is the managed variant.
    pub fn as_managed_mut(&mut self) -> Option<&mut ManagedActorMeshRef<A>> {
        match self {
            Self::Managed(managed) => Some(managed),
            Self::Data(_) => None,
        }
    }

    /// Return the mesh id.
    pub fn id(&self) -> &ActorMeshId {
        match self {
            Self::Managed(managed) => managed.id(),
            Self::Data(data) => data.id(),
        }
    }

    /// Cast a message to all the actors in this mesh.
    ///
    /// This initiates delivery without waiting for it; use [`Self::monitor`] to
    /// observe actors that stop or fail.
    pub fn cast<M>(&self, cx: &impl context::Actor, message: M) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        match self {
            Self::Managed(m) => m.cast(cx, message),
            Self::Data(d) => d.cast(cx, message),
        }
    }

    pub fn cast_with_headers<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        self.cast_with_return_undeliverable(cx, caller_headers, message, true)
    }

    /// Cast `message` with explicit undeliverable-return behavior.
    pub fn cast_with_return_undeliverable<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        match self {
            Self::Managed(m) => {
                m.cast_with_return_undeliverable(cx, caller_headers, message, return_undeliverable)
            }
            Self::Data(d) => {
                d.cast_with_return_undeliverable(cx, caller_headers, message, return_undeliverable)
            }
        }
    }

    /// Return the next supervision event observed on this mesh.
    pub async fn next_supervision_event(
        &self,
        cx: &impl context::Actor,
    ) -> Result<MeshFailure, anyhow::Error> {
        match self {
            Self::Managed(managed) => managed.next_supervision_event(cx).await,
            Self::Data(data) => Ok(data.next_supervision_event(cx).await),
        }
    }

    /// See [`ManagedActorMeshRef::clone_with_supervision_receiver`].
    pub fn clone_with_supervision_receiver(&self) -> Self {
        match self {
            Self::Managed(m) => Self::Managed(Box::new(m.clone_with_supervision_receiver())),
            Self::Data(d) => Self::Data(d.clone()),
        }
    }

    pub(crate) fn record_stopped(&self, cx: &impl context::Actor, status: ActorStatus) {
        self.as_managed()
            .expect("only managed actor meshes record local stopped state")
            .record_stopped(cx, status);
    }

    /// Create a new, independent monitor over every rank.
    pub fn monitor(&self, cx: &impl context::Actor) -> MeshMonitor {
        let display_names = match self {
            Self::Managed(_) => None,
            Self::Data(data) => data.member_display_names(),
        };
        let domain = match self {
            Self::Managed(managed) => managed.cast_domain.unmaterialized(),
            Self::Data(data) => data.cast_domain.unmaterialized(),
        };
        MeshMonitor::spawn(cx, domain, true)
            .with_mesh_id(self.id().clone())
            .with_display_names(display_names)
            .expect("display names must share the monitored region")
    }
}

impl<A: Referable> Clone for ActorMeshRef<A> {
    fn clone(&self) -> Self {
        match self {
            Self::Managed(m) => Self::Managed(m.clone()),
            Self::Data(d) => Self::Data(d.clone()),
        }
    }
}

impl<A: Referable> fmt::Display for ActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Managed(m) => write!(f, "{}", m),
            Self::Data(d) => write!(f, "{:?}", d),
        }
    }
}

impl<A: Referable> fmt::Debug for ActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Managed(m) => write!(f, "{:?}", m),
            Self::Data(d) => write!(f, "{:?}", d),
        }
    }
}

impl<A: Referable> PartialEq for ActorMeshRef<A> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Managed(a), Self::Managed(b)) => a == b,
            (Self::Data(a), Self::Data(b)) => a == b,
            _ => false,
        }
    }
}
impl<A: Referable> Eq for ActorMeshRef<A> {}

impl<A: Referable> Hash for ActorMeshRef<A> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Managed(m) => {
                0u8.hash(state);
                m.hash(state);
            }
            Self::Data(d) => {
                1u8.hash(state);
                d.hash(state);
            }
        }
    }
}

impl<A: Referable> Serialize for ActorMeshRef<A> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let repr = match self {
            Self::Managed(m) => ActorMeshRefRepr::<A>::Managed(Box::new((
                m.id.clone(),
                m.proc_mesh_id.clone(),
                m.controller.clone(),
                m.cast_domain.clone(),
            ))),
            Self::Data(d) => ActorMeshRefRepr::<A>::Data(d.clone()),
        };
        repr.serialize(serializer)
    }
}

impl<'de, A: Referable> Deserialize<'de> for ActorMeshRef<A> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(match ActorMeshRefRepr::<A>::deserialize(deserializer)? {
            ActorMeshRefRepr::Managed(boxed) => {
                let (id, proc_mesh_id, controller, cast_domain) = *boxed;
                Self::Managed(Box::new(ManagedActorMeshRef::with_cast_domain(
                    id,
                    proc_mesh_id,
                    controller,
                    cast_domain,
                    DEFAULT_PAGE,
                )))
            }
            ActorMeshRefRepr::Data(data) => Self::Data(data),
        })
    }
}

impl<A: Referable> view::Ranked for ActorMeshRef<A> {
    type Item = ActorRef<A>;

    fn region(&self) -> &Region {
        match self {
            Self::Managed(managed) => managed.as_ref().region(),
            Self::Data(data) => data.region(),
        }
    }

    fn get(&self, rank: usize) -> Option<&Self::Item> {
        match self {
            Self::Managed(managed) => managed.as_ref().get(rank),
            Self::Data(data) => data.get(rank),
        }
    }
}

impl<A: Referable> view::RankedSliceable for ActorMeshRef<A> {
    fn sliced(&self, region: Region) -> Self {
        match self {
            Self::Managed(managed) => Self::Managed(Box::new(managed.as_ref().sliced(region))),
            Self::Data(data) => Self::Data(data.sliced(region)),
        }
    }
}

impl<A: Referable> PartialEq for DataActorMeshRef<A> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.members == other.members
    }
}
impl<A: Referable> Eq for DataActorMeshRef<A> {}

impl<A: Referable> Hash for DataActorMeshRef<A> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.members.hash(state);
    }
}

/// Influences paging behavior for the lazy cache. Smaller pages
/// reduce over-allocation for sparse access; larger pages reduce the
/// number of heap allocations for contiguous scans.
const DEFAULT_PAGE: usize = 1024;

/// A lazily materialized page of ActorRefs.
struct Page<A: Referable> {
    slots: Box<[OnceCell<ActorRef<A>>]>,
}

impl<A: Referable> Page<A> {
    fn new(len: usize) -> Self {
        let mut v = Vec::with_capacity(len);
        for _ in 0..len {
            v.push(OnceCell::new());
        }
        Self {
            slots: v.into_boxed_slice(),
        }
    }
}

#[derive(Default)]
struct HealthState {
    unhealthy_event: Option<Unhealthy>,
    crashed_ranks: HashMap<usize, ActorSupervisionEvent>,
}

impl HealthState {
    fn failure_for_region(&self, region: &Region) -> Option<MeshFailure> {
        let unhealthy = self.unhealthy_event.as_ref()?;
        let mut failure = match unhealthy {
            Unhealthy::StreamClosed(failure) | Unhealthy::Crashed(failure) => failure.clone(),
        };
        if failure.crashed_ranks.is_empty() {
            return Some(failure);
        }
        let mut crashed_ranks = self
            .crashed_ranks
            .keys()
            .copied()
            .filter(|rank| region.slice().contains(*rank))
            .collect::<Vec<_>>();
        crashed_ranks.sort_unstable();
        if crashed_ranks.is_empty() {
            return None;
        }
        failure.crashed_ranks = crashed_ranks;
        Some(failure)
    }
}

impl std::fmt::Debug for HealthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealthState")
            .field("unhealthy_event", &self.unhealthy_event)
            .field("crashed_ranks", &self.crashed_ranks)
            .finish()
    }
}

#[derive(Clone)]
enum MessageOrFailure<M: Send + Sync + Clone + Default + 'static> {
    Message(M),
    // anyhow::Error and MailboxError are not clone-able, which we need to move
    // out of a tokio watch Ref.
    Failure(String),
    Timeout,
}

impl<M: Send + Sync + Clone + Default + 'static> Default for MessageOrFailure<M> {
    fn default() -> Self {
        Self::Message(M::default())
    }
}

fn default_cast_tiling_policy() -> TilingPolicy {
    TilingPolicy::BoundedFanout {
        fanout: hyperactor_config::global::get(MAX_CAST_FANOUT).into(),
    }
}

#[derive(Clone)]
pub(crate) struct ActorMeshCastDomain {
    id: CastDomainId,
    destinations: Arc<ValueMesh<CastDestination>>,
    tiling_policy: TilingPolicy,
    cast_domain: ActorLocal<CastDomainRef>,
}

impl std::fmt::Debug for ActorMeshCastDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorMeshCastDomain")
            .field("id", &self.id)
            .field("destinations", &self.destinations)
            .field("tiling_policy", &self.tiling_policy)
            .finish_non_exhaustive()
    }
}

impl ActorMeshCastDomain {
    pub(crate) fn new(destinations: Arc<ValueMesh<CastDestination>>) -> Self {
        Self::derived(destinations, default_cast_tiling_policy())
    }

    /// A domain whose id is derived from its destinations and tiling policy,
    /// so equal member sets share relay routing state.
    fn derived(destinations: Arc<ValueMesh<CastDestination>>, tiling_policy: TilingPolicy) -> Self {
        Self::with_config(
            CastDomainId::for_destinations(&destinations, tiling_policy),
            destinations,
            tiling_policy,
        )
    }

    fn with_config(
        id: CastDomainId,
        destinations: Arc<ValueMesh<CastDestination>>,
        tiling_policy: TilingPolicy,
    ) -> Self {
        Self {
            id,
            destinations,
            tiling_policy,
            cast_domain: ActorLocal::new(),
        }
    }

    /// Build one routing node per destination, then absorb terminal singleton
    /// destinations into their parent routing nodes without changing the mesh shape.
    ///
    /// Input:
    ///
    /// ```text
    /// normal mesh with bounded fanout 2:
    ///
    /// cast_0 {actor_0}
    /// |-- cast_1 {actor_1}
    /// |   `-- cast_2 {actor_2}
    /// `-- cast_3 {actor_3}
    /// ```
    ///
    /// Output:
    ///
    /// ```text
    /// [Some(cast_0 {actor_0, actor_3}), Some(cast_1 {actor_1, actor_2}), None, None]
    /// ```
    fn cast_node_mesh(&self) -> anyhow::Result<ValueMesh<Option<CastNode>>> {
        let nodes = self
            .destinations
            .values()
            .map(|destination| {
                CastNode::new(
                    CastActor::ref_for_proc(destination.actor().proc_addr()),
                    vec![destination],
                )
            })
            .collect::<Vec<_>>();

        let nodes = ValueMesh::new(self.destinations.region().clone(), nodes)?;
        let ranks = nodes.region().slice().iter().collect::<Vec<_>>();
        let mut nodes_by_rank = ranks
            .iter()
            .copied()
            .zip(nodes.values().map(CastNode::into_parts))
            .collect::<HashMap<_, _>>();

        self.tiling_policy
            .visit_terminal_edges(nodes.region(), |parent_rank, child_rank| {
                let (_, destinations) = nodes_by_rank
                    .remove(&child_rank)
                    .expect("terminal child rank must contain a cast node");

                nodes_by_rank
                    .get_mut(&parent_rank)
                    .expect("parent rank must contain a cast node")
                    .1
                    .extend(destinations);
            });

        let nodes = ranks
            .into_iter()
            .map(|rank| {
                nodes_by_rank
                    .remove(&rank)
                    .map(|(cast_actor, destinations)| CastNode::new(cast_actor, destinations))
            })
            .collect::<Vec<_>>();

        ValueMesh::new(self.destinations.region().clone(), nodes).map_err(Into::into)
    }

    pub(crate) fn ensure_materialized(
        &self,
        cx: &impl context::Actor,
        headers: &Flattrs,
    ) -> anyhow::Result<CastDomainRef> {
        if let hyperactor::actor_local::Entry::Occupied(cast_domain) = self.cast_domain.entry(cx) {
            return Ok(cast_domain.get().clone());
        }

        let nodes = Arc::new(self.cast_node_mesh()?);
        let cast_domain =
            self.id
                .clone()
                .materialize(cx, nodes, self.tiling_policy, headers.clone())?;

        self.cast_domain.entry(cx).or_insert(cast_domain.clone());

        Ok(cast_domain)
    }

    pub(crate) fn cast<M: RemoteMessage>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> anyhow::Result<()> {
        if self.region().num_ranks() == 1 {
            let destination = self
                .destinations
                .get(0)
                .expect("a singleton cast domain has a destination");
            return destination.cast(cx, headers, message, return_undeliverable);
        }
        self.ensure_materialized(cx, &headers)?
            .cast_with_return_undeliverable(cx, headers, message, return_undeliverable)
    }

    pub(crate) fn region(&self) -> &Region {
        self.destinations.region()
    }

    /// A copy of this domain without its senders' routing handles, which the
    /// copy materializes anew.
    ///
    /// A monitor holds such a copy: a copy shares the original's actor-local
    /// handle slot, and dropping the last reference to that slot locks the
    /// actor-local storage, which a monitor stored in actor-local storage may
    /// already hold.
    pub(crate) fn unmaterialized(&self) -> Self {
        Self::with_config(
            self.id.clone(),
            self.destinations.clone(),
            self.tiling_policy,
        )
    }

    /// Each member's routing destination, by rank.
    pub(crate) fn destinations(&self) -> &ValueMesh<CastDestination> {
        &self.destinations
    }

    /// The domain's identifier.
    pub(crate) fn id(&self) -> &CastDomainId {
        &self.id
    }
}

impl Serialize for ActorMeshCastDomain {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        (&self.id, &self.destinations, self.tiling_policy).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ActorMeshCastDomain {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let (id, destinations, tiling_policy) =
            <(CastDomainId, Arc<ValueMesh<CastDestination>>, TilingPolicy)>::deserialize(
                deserializer,
            )?;

        Ok(Self {
            id,
            destinations,
            tiling_policy,
            cast_domain: ActorLocal::new(),
        })
    }
}

/// Turn the single-owner PortReceiver into a watch receiver, which can be
/// cloned and subscribed to. Requires a default message to pre-populate with.
/// Option can be used as M to provide a default of None.
fn into_watch<M: Send + Sync + Clone + Default + 'static>(
    mut rx: PortReceiver<M>,
) -> watch::Receiver<MessageOrFailure<M>> {
    let (sender, receiver) = watch::channel(MessageOrFailure::<M>::default());
    // Apply a watchdog timeout to the supervision stream. If no
    // supervision message (healthy or unhealthy) is observed within
    // this window, we assume the controller is unreachable and
    // surface a terminal failure on the watch channel. This is a
    // watchdog against indefinite silence, not a message-delivery
    // guarantee, and may conservatively treat a quiet but healthy
    // controller as failed.
    let timeout = hyperactor_config::global::get(SUPERVISION_WATCHDOG_TIMEOUT);
    let poll_frequency = hyperactor_config::global::get(SUPERVISION_POLL_FREQUENCY);
    let get_actor_state_max_idle = hyperactor_config::global::get(GET_ACTOR_STATE_MAX_IDLE);
    let get_proc_state_max_idle = hyperactor_config::global::get(GET_PROC_STATE_MAX_IDLE);
    let total_time = poll_frequency + get_actor_state_max_idle + get_proc_state_max_idle;
    if timeout < total_time {
        tracing::warn!(
            "HYPERACTOR_MESH_SUPERVISION_WATCHDOG_TIMEOUT={} is too short. It should be >= {} (SUPERVISION_POLL_FREQUENCY={} + GET_ACTOR_STATE_MAX_IDLE={} + GET_PROC_STATE_MAX_IDLE={})",
            humantime::format_duration(timeout),
            humantime::format_duration(total_time),
            humantime::format_duration(poll_frequency),
            humantime::format_duration(get_actor_state_max_idle),
            humantime::format_duration(get_proc_state_max_idle),
        );
    }
    tokio::spawn(async move {
        loop {
            let message = match tokio::time::timeout(timeout, rx.recv()).await {
                Ok(Ok(msg)) => MessageOrFailure::Message(msg),
                Ok(Err(e)) => MessageOrFailure::Failure(e.to_string()),
                Err(_) => MessageOrFailure::Timeout,
            };
            let is_failure = matches!(
                message,
                MessageOrFailure::Failure(_) | MessageOrFailure::Timeout
            );
            if sender.send(message).is_err() {
                // After a sending error, exit the task.
                break;
            }
            if is_failure {
                // No need to keep polling if we've received an error or timeout.
                break;
            }
        }
    });
    receiver
}

/// The managed variant of [`ActorMeshRef`]: a controller-backed reference to a
/// stable snapshot of a legacy [`ActorMesh`], over a dense `ndslice` region.
pub struct ManagedActorMeshRef<A: Referable> {
    id: ActorMeshId,
    /// Id of the proc mesh backing this actor mesh, if any. Retained as a
    /// lightweight id (not the `ProcMeshRef`) so telemetry can derive the same
    /// mesh id as creation time without holding proc-mesh state. `None` for
    /// meshes not backed by a user proc mesh (e.g. the host-agent mesh).
    proc_mesh_id: Option<ProcMeshId>,
    /// Reference to a remote controller actor living on the proc that spawned
    /// the actors in this ref. If None, the actor mesh was already stopped, or
    /// this is a mesh ref to a "system actor" which has no controller and should
    /// not be stopped. If Some, the actor mesh may still be stopped, and the
    /// next_supervision_event function can be used to alert that the mesh has
    /// stopped.
    controller: Option<ActorRef<ActorMeshController<A>>>,

    /// Cast-domain handle for this mesh view.
    ///
    /// A cast domain is the `hyperactor_cast` routing state used to deliver a
    /// mesh-wide cast without iterating over every destination actor. The
    /// descriptor can be carried by pure slices; routing setup is fenced by the
    /// first cast from the caller that uses this ref.
    cast_domain: ActorMeshCastDomain,
    /// Recorded health issues with the mesh, to quickly consult before sending
    /// out any casted messages. This is a locally updated copy of the authoritative
    /// state stored on the ActorMeshController.
    health_state: ActorLocal<HealthState>,
    /// Shared cloneable receiver for supervision events, used by next_supervision_event.
    /// Needs tokio mutex because it is held across an await point.
    /// Should not be shared across actors because each actor context needs its
    /// own subscriber.
    receiver: ActorLocal<
        Arc<
            tokio::sync::Mutex<(
                PortRef<Option<MeshFailure>>,
                watch::Receiver<MessageOrFailure<Option<MeshFailure>>>,
            )>,
        >,
    >,
    /// Lazily allocated collection of pages:
    /// - The outer `OnceCell` defers creating the vector until first
    ///   use.
    /// - The `Vec` holds slots for multiple pages.
    /// - Each slot is itself a `OnceCell<Box<Page<A>>>`, so that each
    ///   page can be initialized on demand.
    /// - A `Page<A>` is a boxed slice of `OnceCell<ActorRef<A>>`,
    ///   i.e. the actual storage for actor references within that
    ///   page.
    pages: OnceCell<Vec<OnceCell<Box<Page<A>>>>>,
    // Page size knob (not serialize; defaults after deserialize).
    page_size: usize,
}

impl<A: Referable> ManagedActorMeshRef<A> {
    fn cached_failure(&self, cx: &impl context::Actor) -> Option<MeshFailure> {
        let health_state = self.health_state.entry(cx).or_default();
        health_state.get().failure_for_region(self.region())
    }

    /// Cast a message to all the actors in this mesh
    #[allow(clippy::result_large_err)]
    pub fn cast<M>(&self, cx: &impl context::Actor, message: M) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        self.cast_with_headers(cx, &Flattrs::new(), message)
    }

    /// Cast a message to all the actors in this mesh, merging
    /// caller-supplied `caller_headers` into the per-rank envelope
    /// headers before send. Used to propagate caller-known context
    /// (e.g. operation-context keys marked with `OPERATION_CONTEXT_HEADER`)
    /// onto the outgoing request so receivers can project it back
    /// onto replies.
    #[allow(clippy::result_large_err)]
    pub fn cast_with_headers<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        self.cast_with_return_undeliverable(cx, caller_headers, message, true)
    }

    /// Cast `message` with explicit undeliverable-return behavior.
    #[expect(
        clippy::result_large_err,
        reason = "actor mesh errors preserve casting and mesh failure context"
    )]
    pub fn cast_with_return_undeliverable<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        if self.len() == 0 {
            return Ok(());
        }
        let mut headers = caller_headers.clone();
        self.emit_sent_message_telemetry(cx, self.region(), &mut headers);
        headers.set(
            casting::CAST_ORIGINATING_SENDER,
            cx.instance().self_addr().clone(),
        );
        headers.set(crate::casting::CAST_ACTOR_MESH_ID, self.id.clone());

        self.cast_domain
            .cast(cx, headers, message, return_undeliverable)
            .map_err(|e| Error::CastingError(self.id.clone(), e))
    }

    /// Cast a message to one randomly chosen actor in this mesh, merging
    /// caller-supplied `caller_headers` into the outgoing envelope.
    #[allow(clippy::result_large_err)]
    pub fn cast_choose_with_headers<M>(
        &self,
        cx: &impl context::Actor,
        caller_headers: &Flattrs,
        message: M,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage + Clone,
    {
        let num_ranks = self.cast_domain.region().num_ranks();
        if num_ranks == 0 {
            return Ok(());
        }
        let mut headers = caller_headers.clone();
        self.emit_sent_message_telemetry(
            cx,
            &Region::new(
                Vec::new(),
                ndslice::Slice::new(0, Vec::new(), Vec::new())
                    .expect("zero-dimensional slice is valid"),
            ),
            &mut headers,
        );

        let rank_index = rand::random::<u64>() as usize % num_ranks;

        let point = self
            .cast_domain
            .region()
            .extent()
            .point_of_rank(rank_index)
            .map_err(|err| Error::CastingError(self.id.clone(), err.into()))?;

        let actor = self.materialize(rank_index).ok_or_else(|| {
            Error::CastingError(
                self.id.clone(),
                anyhow::anyhow!("missing actor for chosen rank {rank_index}"),
            )
        })?;

        self.post_cast_direct(cx, point, actor, message, &headers)
    }

    fn emit_sent_message_telemetry(
        &self,
        cx: &impl context::Actor,
        region: &Region,
        headers: &mut Flattrs,
    ) {
        let actor_mesh_id = match &self.proc_mesh_id {
            Some(proc_mesh_id) => telemetry_actor_mesh_id(proc_mesh_id, &self.id),
            // No backing proc mesh (e.g. the host-agent mesh): key telemetry
            // on the actor mesh id alone.
            None => hyperactor_telemetry::hash_to_u64(&self.id),
        };
        notify_sent_message(cx, actor_mesh_id, region, headers);
    }

    #[allow(clippy::result_large_err)]
    fn post_cast_direct<M>(
        &self,
        cx: &impl context::Actor,
        point: ndslice::Point,
        actor: &ActorRef<A>,
        message: M,
        caller_headers: &Flattrs,
    ) -> crate::Result<()>
    where
        A: RemoteHandles<M>,
        M: RemoteMessage,
    {
        let create_rank = point.rank();
        let mut headers = caller_headers.clone();
        casting::set_cast_info_on_headers(&mut headers, point, cx.instance().self_addr().clone());

        // Make sure that we rewrite ranks, as these may be used for
        // bootstrapping actors.
        let mut data = wirevalue::Any::<wirevalue::encoding::Multipart>::serialize(&message)
            .map_err(|e| Error::CastingError(self.id.clone(), e.into()))?;
        data.visit_multipart_parts_mut::<resource::RankRepr, anyhow::Error>(
            |resource::RankRepr(rank)| {
                *rank = Some(create_rank);
                Ok(())
            },
        )
        .map_err(|e| Error::CastingError(self.id.clone(), e))?;
        let rebound_message = data
            .deserialized_unchecked()
            .map_err(|e| Error::CastingError(self.id.clone(), e.into()))?;
        actor.post_with_headers(cx, headers, rebound_message);
        Ok(())
    }

    pub(crate) fn new(
        id: ActorMeshId,
        proc_mesh_id: Option<ProcMeshId>,
        controller: Option<ActorRef<ActorMeshController<A>>>,
        destinations: Arc<ValueMesh<CastDestination>>,
    ) -> Self {
        Self::with_page_size(id, proc_mesh_id, DEFAULT_PAGE, controller, destinations)
    }

    pub fn id(&self) -> &ActorMeshId {
        &self.id
    }

    pub(crate) fn with_page_size(
        id: ActorMeshId,
        proc_mesh_id: Option<ProcMeshId>,
        page_size: usize,
        controller: Option<ActorRef<ActorMeshController<A>>>,
        destinations: Arc<ValueMesh<CastDestination>>,
    ) -> Self {
        Self::with_cast_domain(
            id,
            proc_mesh_id,
            controller,
            ActorMeshCastDomain::new(destinations),
            page_size,
        )
    }

    fn with_cast_domain(
        id: ActorMeshId,
        proc_mesh_id: Option<ProcMeshId>,
        controller: Option<ActorRef<ActorMeshController<A>>>,
        cast_domain: ActorMeshCastDomain,
        page_size: usize,
    ) -> Self {
        Self {
            id,
            proc_mesh_id,
            controller,
            cast_domain,
            health_state: ActorLocal::new(),
            receiver: ActorLocal::new(),
            pages: OnceCell::new(),
            page_size: page_size.max(1),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.cast_domain.region().num_ranks()
    }

    pub fn controller(&self) -> &Option<ActorRef<ActorMeshController<A>>> {
        &self.controller
    }

    fn take_controller(&mut self) -> Option<ActorRef<ActorMeshController<A>>> {
        self.controller.take()
    }

    fn set_controller(&mut self, controller: Option<ActorRef<ActorMeshController<A>>>) {
        self.controller = controller;
    }

    fn ensure_pages(&self) -> &Vec<OnceCell<Box<Page<A>>>> {
        let n = self.len().div_ceil(self.page_size); // ⌈len / page_size⌉
        self.pages
            .get_or_init(|| (0..n).map(|_| OnceCell::new()).collect())
    }

    fn materialize(&self, rank: usize) -> Option<&ActorRef<A>> {
        let len = self.len();
        if rank >= len {
            return None;
        }
        let cast_domain = &self.cast_domain;
        let p = self.page_size;
        let page_ix = rank / p;
        let local_ix = rank % p;

        let pages = self.ensure_pages();
        let page = pages[page_ix].get_or_init(|| {
            // Last page may be partial.
            let base = page_ix * p;
            let remaining = len - base;
            let page_len = remaining.min(p);
            Box::new(Page::<A>::new(page_len))
        });

        Some(page.slots[local_ix].get_or_init(|| {
            // AM-1: see module doc. Cast destinations have the same dense
            // local-rank order as this mesh ref's region.
            debug_assert!(rank < self.len(), "rank must be within [0, len)");
            ActorRef::attest(
                Ranked::get(cast_domain.destinations.as_ref(), rank)
                    .map(CastDestination::actor)
                    .expect("rank must be present in cast-domain member map")
                    .clone(),
            )
        }))
    }

    fn init_supervision_receiver(
        controller: &ActorRef<ActorMeshController<A>>,
        cx: &impl context::Actor,
    ) -> (
        PortRef<Option<MeshFailure>>,
        watch::Receiver<MessageOrFailure<Option<MeshFailure>>>,
    ) {
        let (tx, rx) = cx.mailbox().open_port();
        let tx = tx.bind();
        controller.post(cx, Subscribe(tx.clone()));
        (tx, into_watch(rx))
    }

    /// Returns the next supervision event occurring on this mesh. Await this
    /// simultaneously with the return result of a message (such as awaiting a reply after a cast)
    /// to get back a message that indicates the actor that failed, instead of
    /// waiting forever for a reply.
    /// If there are multiple simultaneous awaits of next_supervision_event,
    /// all of them will receive the same event.
    pub async fn next_supervision_event(
        &self,
        cx: &impl context::Actor,
    ) -> Result<MeshFailure, anyhow::Error> {
        if let Some(failure) = self.cached_failure(cx) {
            tracing::debug!(
                actor_mesh = %self.id,
                crashed_ranks = ?failure.crashed_ranks,
                "returning cached supervision failure"
            );
            return Ok(failure);
        }
        let controller = if let Some(c) = self.controller() {
            c
        } else {
            return Err(anyhow::anyhow!(
                "unexpected healthy state while controller is gone"
            ));
        };
        let rx = {
            // Make sure to create only one PortReceiver per context.
            let entry = self.receiver.entry(cx).or_insert_with(|| {
                Arc::new(tokio::sync::Mutex::new(Self::init_supervision_receiver(
                    controller, cx,
                )))
            });
            // Need to clone so the lifetime is disconnected from entry, which
            // isn't Send so can't be held across an await point.
            Arc::clone(entry.get())
        };
        let message = {
            let mut rx = rx.lock().await;
            let subscriber_port = rx.0.clone();
            let message =
                rx.1.wait_for(|message| {
                    // Filter out messages that do not apply to these ranks. This
                    // is relevant for slices since we get messages back for the
                    // whole mesh.
                    if let MessageOrFailure::Message(message) = message {
                        if let Some(message) = &message {
                            let region = self.region().slice();
                            if message.crashed_ranks.is_empty() {
                                // Whole-mesh event (e.g. mesh stop).
                                true
                            } else {
                                // Accept if any crashed rank overlaps with
                                // this slice's region.
                                message.crashed_ranks.iter().any(|r| region.contains(*r))
                            }
                        } else {
                            // Filter out messages that are not failures. These are used
                            // to ensure the controller is still reachable, but are not
                            // otherwise interesting.
                            false
                        }
                    } else {
                        // either failure case is interesting
                        true
                    }
                })
                .await?;
            let message = message.clone();
            let is_failure = matches!(
                message,
                MessageOrFailure::Failure(_) | MessageOrFailure::Timeout
            );
            if is_failure {
                // In failure cases, the receiver is dropped, so we can unsubscribe
                // from the controller. The controller can detect this
                // on its own, but an explicit unsubscribe prevents error logs
                // about this receiver being unreachable.
                let mut port = controller.port();
                // We don't care if the controller is unreachable for an unsubscribe.
                port.return_undeliverable(false);
                let _ = port.post(cx, Unsubscribe(subscriber_port));
            }
            // If we successfully got a message back, we can't unsubscribe because
            // the receiver might be shared with other calls to next_supervision_event,
            // or with clones of this ActorMeshRef.
            match message {
                MessageOrFailure::Message(message) => Ok::<MeshFailure, anyhow::Error>(
                    message.expect("filter excludes any None messages"),
                ),
                MessageOrFailure::Failure(failure) => Err(anyhow::anyhow!("{}", failure)),
                MessageOrFailure::Timeout => {
                    // Treat timeout from controller as a supervision failure,
                    // the controller is unreachable.
                    Ok(MeshFailure {
                        actor_mesh_name: Some(self.id().to_string()),
                        event: ActorSupervisionEvent::new(
                            controller.actor_addr().clone(),
                            None,
                            ActorStatus::generic_failure(format!(
                                "timed out reaching controller {} for mesh {}. Assuming controller's proc is dead",
                                controller.actor_addr(),
                                self.id()
                            )),
                            None,
                        ),
                        crashed_ranks: vec![],
                        // MFCA-4: synthesized locally when the controller is
                        // unreachable, not a controller report.
                        reporting_controller: None,
                    })
                }
            }?
        };
        // Update the health state now that we have received a message.
        let event = &message.event;
        // Make sure not to hold this lock across an await point.
        let mut entry = self.health_state.entry(cx).or_default();
        let health_state = entry.get_mut();
        if let ActorStatus::Failed(_) = event.actor_status {
            for &rank in &message.crashed_ranks {
                health_state.crashed_ranks.insert(rank, event.clone());
            }
        }
        health_state.unhealthy_event = match &event.actor_status {
            ActorStatus::Failed(_) => Some(Unhealthy::Crashed(message.clone())),
            ActorStatus::Stopped(_) => Some(Unhealthy::StreamClosed(message.clone())),
            _ => None,
        };
        Ok(message)
    }

    /// Record a synthetic "stopped" unhealthy event so future casts through this
    /// ref (and its slices) observe the mesh as no longer live.
    pub(crate) fn record_stopped(&self, cx: &impl context::Actor, status: ActorStatus) {
        let mut entry = self.health_state.entry(cx).or_default();
        let health_state = entry.get_mut();
        health_state.unhealthy_event = Some(Unhealthy::StreamClosed(MeshFailure {
            actor_mesh_name: Some(self.id().to_string()),
            event: ActorSupervisionEvent::new(
                // Use an actor id from the mesh.
                self.get(0)
                    .expect("mesh must have at least one rank")
                    .actor_addr()
                    .clone(),
                None,
                status,
                None,
            ),
            crashed_ranks: vec![],
            // MFCA-4: synthesized locally by the mesh handle, not a controller
            // report.
            reporting_controller: None,
        }));
    }

    /// Same as Clone, but includes a shared supervision receiver. This copy will
    /// share the same health state and get the same supervision events.
    /// Will have a separate cache.
    pub fn clone_with_supervision_receiver(&self) -> Self {
        Self {
            id: self.id.clone(),
            proc_mesh_id: self.proc_mesh_id.clone(),
            controller: self.controller.clone(),
            cast_domain: self.cast_domain.clone(),
            health_state: self.health_state.clone(),
            receiver: self.receiver.clone(),
            // Cache does not support Clone at this time.
            pages: OnceCell::new(),
            page_size: self.page_size,
        }
    }
}

impl<A: Referable> Clone for ManagedActorMeshRef<A> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            proc_mesh_id: self.proc_mesh_id.clone(),
            controller: self.controller.clone(),
            cast_domain: self.cast_domain.clone(),
            // Cloning should not use the same health state or receiver, because
            // it should make a new subscriber.
            health_state: ActorLocal::new(),
            receiver: ActorLocal::new(),
            pages: OnceCell::new(), // No clone cache.
            page_size: self.page_size,
        }
    }
}

impl<A: Referable> fmt::Display for ManagedActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}@{}",
            self.id,
            A::typename(),
            self.cast_domain.region()
        )
    }
}

impl<A: Referable> PartialEq for ManagedActorMeshRef<A> {
    fn eq(&self, other: &Self) -> bool {
        // Value identity: the same mesh (`id`) over the same `region`. `id` is
        // cloned through `sliced()` and preserved across serialization, and the
        // members are a function of `(id, region)`, so this captures "same
        // actors." The cast domain's `domain_id` is a freshly-minted per-slice
        // routing token (`Uid::anonymous()`), so it is deliberately excluded —
        // two independent slices to the same region denote the same actors and
        // must compare equal.
        self.id == other.id && self.cast_domain.region() == other.cast_domain.region()
    }
}
impl<A: Referable> Eq for ManagedActorMeshRef<A> {}

impl<A: Referable> Hash for ManagedActorMeshRef<A> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.cast_domain.region().hash(state);
    }
}

impl<A: Referable> fmt::Debug for ManagedActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorMeshRef")
            .field("region", self.cast_domain.region())
            .field("id", &self.id)
            .field("page_size", &self.page_size)
            .finish_non_exhaustive() // No print cache.
    }
}

// Implement Serialize manually, without requiring A: Serialize
impl<A: Referable> Serialize for ManagedActorMeshRef<A> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Serialize only the fields that don't depend on A.
        (
            &self.id,
            &self.proc_mesh_id,
            &self.controller,
            &self.cast_domain,
        )
            .serialize(serializer)
    }
}

// Implement Deserialize manually, without requiring A: Deserialize
impl<'de, A: Referable> Deserialize<'de> for ManagedActorMeshRef<A> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let (id, proc_mesh_id, controller, cast_domain) = <(
            ActorMeshId,
            Option<ProcMeshId>,
            Option<ActorRef<ActorMeshController<A>>>,
            ActorMeshCastDomain,
        )>::deserialize(deserializer)?;
        Ok(Self::with_cast_domain(
            id,
            proc_mesh_id,
            controller,
            cast_domain,
            DEFAULT_PAGE,
        ))
    }
}

impl<A: Referable> view::Ranked for ManagedActorMeshRef<A> {
    type Item = ActorRef<A>;

    #[inline]
    fn region(&self) -> &Region {
        self.cast_domain.region()
    }

    #[inline]
    fn get(&self, rank: usize) -> Option<&Self::Item> {
        self.materialize(rank)
    }
}

impl<A: Referable> view::RankedSliceable for ManagedActorMeshRef<A> {
    /// Return a pure slice of this actor mesh.
    ///
    /// This method cannot install routing state because the trait has no caller
    /// context. Instead it carries a lazy cast-domain descriptor. The first cast
    /// through the returned ref posts setup from that caller before sending the
    /// cast message, preserving normal sender-side stream ordering.
    fn sliced(&self, region: Region) -> Self {
        // Slices inherit cached failures that were already observed on the parent
        // mesh ref so new sub-slices do not race the controller replay path.
        // The supervision receiver stays independent because each slice applies
        // its own region filter to future updates.
        debug_assert!(region.is_subset(self.region()));
        Self {
            id: self.id.clone(),
            proc_mesh_id: self.proc_mesh_id.clone(),
            controller: self.controller.clone(),
            cast_domain: ActorMeshCastDomain::new(Arc::new(
                CastDestination::subset(self.cast_domain.destinations.as_ref(), region.clone())
                    .expect("actor mesh slice must preserve its destination nodes"),
            )),
            health_state: self.health_state.clone(),
            receiver: ActorLocal::new(),
            pages: OnceCell::new(),
            page_size: self.page_size,
        }
    }
}

#[cfg(all(test, fbcode_build))]
mod tests {

    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::num::NonZeroUsize;
    use std::ops::Deref;
    use std::sync::Arc;

    use async_trait::async_trait;
    use hyperactor::ActorAddr;
    use hyperactor::ActorRef;
    use hyperactor::Endpoint as _;
    use hyperactor::Gateway;
    use hyperactor::Proc;
    use hyperactor::ProcAddr;
    use hyperactor::ProcId;
    use hyperactor::StatusMessage;
    use hyperactor::Uid;
    use hyperactor::actor::ActorErrorKind;
    use hyperactor::actor::ActorStatus;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::context::Actor as _;
    use hyperactor::context::Mailbox as _;
    use hyperactor::id::Label;
    use hyperactor::mailbox;
    use hyperactor::mailbox::BoxedMailboxSender;
    use hyperactor::mailbox::MailboxSender;
    use hyperactor::mailbox::MessageEnvelope;
    use hyperactor::mailbox::PortHandle;
    use hyperactor::mailbox::Undeliverable;
    use hyperactor::supervision::ActorSupervisionEvent;
    use hyperactor::supervision::SupervisionObservation;
    use hyperactor_cast::TilingPolicy;
    use hyperactor_cast::cast_actor::CastDestination;
    use hyperactor_cast::cast_actor::CastDomainId;
    use hyperactor_remote::ActorSpawner;
    use hyperactor_remote::actor_spawner::SpawnActor;
    use ndslice::Extent;
    use ndslice::Region;
    use ndslice::Slice;
    use ndslice::ViewExt;
    use ndslice::extent;
    use ndslice::view::Ranked;
    use ndslice::view::RankedSliceable;
    use timed_test::assert_no_process_leak;
    use timed_test::async_timed_test;
    use tokio::sync::mpsc;
    use tokio::time::Duration;

    use super::ActorMesh;
    use super::DataActorMesh;
    use super::DataActorMeshRef;
    use crate::ActorMeshRef;
    use crate::ProcMesh;
    use crate::ValueMesh;
    use crate::actor_mesh::ACTOR_MESH_ID;
    use crate::casting::CAST_POINT;
    use crate::host_mesh::GET_PROC_STATE_MAX_IDLE;
    use crate::host_mesh::PROC_SPAWN_MAX_IDLE;
    use crate::mesh_controller::ActorMeshControlPlane;
    use crate::mesh_controller::ActorMeshController;
    use crate::mesh_controller::SUPERVISION_POLL_FREQUENCY;
    use crate::mesh_id::ActorMeshId;
    use crate::proc_agent::ActorState;
    use crate::proc_mesh::ACTOR_SPAWN_MAX_IDLE;
    use crate::proc_mesh::GET_ACTOR_STATE_MAX_IDLE;
    use crate::proc_mesh::USE_DIRECT_SPAWN;
    use crate::resource;
    use crate::supervision::MeshFailure;
    use crate::supervision::ProcFailure;
    use crate::supervision::typed_proc_failure;
    use crate::test_utils::local_host_mesh;
    use crate::testactor;
    use crate::testing;

    struct SilentPeer(mpsc::UnboundedSender<MessageEnvelope>);

    #[async_trait]
    impl MailboxSender for SilentPeer {
        fn post_unchecked(
            &self,
            envelope: MessageEnvelope,
            _return_handle: PortHandle<Undeliverable<MessageEnvelope>>,
        ) {
            self.0.send(envelope).unwrap();
        }
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_wait_rank_started_ends_on_supervisor_failure() {
        let gateway = Gateway::isolated();
        let proc = Proc::builder()
            .shared_gateway(gateway.clone())
            .build()
            .unwrap();
        let client = proc.client("client");
        let peer_uid = Uid::anonymous();
        let (requests, mut received) = mpsc::unbounded_channel();
        let _peer = gateway.attach_peer(
            peer_uid.clone(),
            BoxedMailboxSender::new(SilentPeer(requests)),
        );
        let actor = ProcAddr::new(
            ProcId::anonymous(),
            gateway.default_location().append_via(peer_uid),
        )
        .actor_addr("uncreated");
        let proxy = client
            .spawn_with_label("proxy", testactor::TestActor)
            .into_any();
        let mut wait = std::pin::pin!(super::wait_rank_started(&client, &actor, &proxy));
        let request = tokio::select! {
            result = &mut wait => panic!("a live silent proc ended the startup wait: {result:?}"),
            request = received.recv() => request.unwrap(),
        };
        assert!(matches!(
            request.deserialized::<StatusMessage>().unwrap(),
            StatusMessage::GetStatus { .. }
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), &mut wait)
                .await
                .is_err(),
            "silence must not end the startup wait"
        );
        assert!(
            received.try_recv().is_err(),
            "the pending query is not retried"
        );

        proxy.stop("lost remote actor").unwrap();
        let status = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("the local supervisor should end the startup wait")
            .expect_err("a stopped supervisor cannot start its actor");
        assert!(status.to_string().contains("supervisor proxy"));
        assert!(status.to_string().contains("lost remote actor"));
    }

    #[test]
    fn cast_node_mesh_preserves_shape_and_removes_terminal_nodes() {
        let proc_addr = ProcAddr::instance(ChannelAddr::Local(9000), "cast_node_mesh");
        let actors = (0..9)
            .map(|rank| proc_addr.actor_addr(format!("actor_{rank}")))
            .collect::<Vec<_>>();
        let destinations = CastDestination::mesh(
            Region::from(ndslice::shape!(row = 3, column = 3)),
            actors.clone(),
        )
        .expect("destination mesh should be valid");
        let cast_domain = super::ActorMeshCastDomain::with_config(
            CastDomainId::new(),
            Arc::new(destinations),
            TilingPolicy::BoundedFanout {
                fanout: NonZeroUsize::new(2).expect("fanout should be nonzero"),
            },
        );
        let nodes = cast_domain
            .cast_node_mesh()
            .expect("cast node mesh should be valid");

        assert_eq!(nodes.region(), cast_domain.destinations.region());

        let destinations_by_node = nodes
            .values()
            .map(|node| {
                node.map(|node| {
                    node.into_parts()
                        .1
                        .into_iter()
                        .map(|destination| destination.actor().clone())
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();

        assert_eq!(
            destinations_by_node,
            vec![
                Some(vec![actors[0].clone()]),
                Some(vec![actors[1].clone(), actors[2].clone()]),
                None,
                Some(vec![actors[3].clone()]),
                Some(vec![actors[4].clone(), actors[5].clone()]),
                None,
                Some(vec![
                    actors[6].clone(),
                    actors[7].clone(),
                    actors[8].clone()
                ]),
                None,
                None,
            ]
        );
    }

    #[test]
    fn test_actor_mesh_ref_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ActorMeshRef<()>>();
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_data_actor_mesh_ref_observes_terminal_status() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = client.spawn_with_label("rank0", testactor::TestActor);
        let actor_ref = target.bind::<testactor::TestActor>();
        let actor_addr = target.actor_addr().clone();
        let mesh = ActorMeshRef::try_new_data(
            ActorMeshId::instance(Label::new("actors").unwrap()),
            extent!(actors = 1).into(),
            vec![actor_ref],
        )
        .expect("data actor mesh ref should be valid");

        let mut wait = Box::pin(mesh.next_supervision_event(&client));
        tokio::select! {
            failure = &mut wait => panic!("unexpected failure before stop: {failure:?}"),
            _ = tokio::task::yield_now() => {}
        }
        target
            .drain_and_stop("rank complete")
            .expect("target should accept stop");

        let failure = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("timed out waiting for data actor supervision")
            .expect("data actor supervision should succeed");
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert_eq!(failure.event.actor_id, actor_addr);
        assert!(matches!(
            failure.event.actor_status,
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_spawner_mesh_spawns_without_waiting_and_stops() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let actor_spawner = client.spawn(ActorSpawner);
        let spawners = DataActorMeshRef::<SpawnActor>::try_new(
            ActorMeshId::singleton(Label::strip("spawners")),
            extent!(procs = 1).into(),
            vec![actor_spawner.bind::<SpawnActor>()],
        )
        .expect("spawner mesh should be valid");
        assert_eq!(
            spawners.proc_addrs().collect::<Vec<_>>(),
            vec![proc.proc_addr()]
        );

        let id = ActorMeshId::singleton(Label::strip("service"));
        let mut actors: DataActorMesh<testactor::TestActor> = spawners
            .spawn(&client, id.clone(), &(), None)
            .expect("spawner mesh should spawn an actor mesh");
        assert_eq!(actors.id(), &id);

        // The spawn returned before the actor started, so this cast is queued
        // behind the spawn request.
        let (reply, mut replies) = mailbox::open_port(&client);
        actors
            .cast(&client, testactor::GetActorId(reply.bind()))
            .expect("cast should reach the spawned mesh");
        let (actor_addr, _) = tokio::time::timeout(Duration::from_secs(5), replies.recv())
            .await
            .expect("timed out waiting for actor reply")
            .expect("actor reply port should remain open");
        assert_eq!(actor_addr.id().uid(), id.uid());
        actors
            .wait_started(&client)
            .await
            .expect("spawned mesh should start");

        let clone = actors.clone();
        actors.stop("test complete".to_string());
        actors.wait_for_terminal(&client).await;
        for mesh in [&actors, &clone, &actors.clone()] {
            mesh.wait_started(&client)
                .await
                .expect("confirmed startup should remain successful after stop");
        }
        actor_spawner
            .drain_and_stop("test complete")
            .expect("actor spawner should accept stop");
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_spawner_mesh_wait_started_after_stop_fails() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let actor_spawner = client.spawn(ActorSpawner);
        let spawners = DataActorMeshRef::<SpawnActor>::try_new(
            ActorMeshId::singleton(Label::strip("spawners")),
            extent!(procs = 1).into(),
            vec![actor_spawner.bind::<SpawnActor>()],
        )
        .expect("spawner mesh should be valid");
        let (entered, mut entering) = client.open_port();
        let mut actors: DataActorMesh<testactor::GatedInitActor> = spawners
            .spawn(
                &client,
                ActorMeshId::instance(Label::strip("gated")),
                &entered.bind(),
                None,
            )
            .expect("spawner mesh should spawn an actor mesh");
        let release = entering.recv().await.expect("actor should enter init");

        let clone = actors.clone();
        actors.stop("test complete".to_string());
        for mesh in [&actors, &clone, &actors.clone()] {
            let error = mesh
                .wait_started(&client)
                .await
                .expect_err("stopping before init completes must fail startup for every clone");
            let crate::Error::ActorSpawnError { statuses } = error else {
                panic!("expected startup failure, got {error}");
            };
            assert_eq!(
                statuses,
                (0..1, resource::Status::Stopping).into(),
                "startup failure should identify the stopped rank"
            );
        }

        release.post(&client, ());
        actors.wait_for_terminal(&client).await;
        actor_spawner
            .drain_and_stop("test complete")
            .expect("actor spawner should accept stop");
    }

    #[test]
    fn test_actor_mesh_ref_data_variant_is_detached_data_structure() {
        let region: Region = extent!(replicas = 2).into();
        let members = vec![
            ActorRef::<testactor::TestActor>::attest(
                ProcAddr::instance(ChannelAddr::Local(9000), "data").actor_addr("rank0"),
            ),
            ActorRef::<testactor::TestActor>::attest(
                ProcAddr::instance(ChannelAddr::Local(9000), "data").actor_addr("rank1"),
            ),
        ];

        let id = ActorMeshId::instance(Label::new("data").unwrap());
        let mesh: ActorMeshRef<testactor::TestActor> =
            ActorMeshRef::try_new_data(id.clone(), region.clone(), members.clone()).unwrap();

        assert_eq!(mesh.id(), &id);
        assert_eq!(mesh.region(), &region);
        assert_eq!(mesh.get(1).unwrap().actor_addr(), members[1].actor_addr());
        assert_eq!(
            mesh.values()
                .map(|actor_ref| actor_ref.actor_addr().clone())
                .collect::<Vec<_>>(),
            members
                .iter()
                .map(|actor_ref| actor_ref.actor_addr().clone())
                .collect::<Vec<_>>()
        );
        let ActorMeshRef::Data(data) = &mesh else {
            panic!("data constructor returned a managed ref");
        };
        assert_eq!(data.members().values().count(), 2);
        let cast_domain_id = data.cast_domain.id.clone();
        assert!(matches!(
            data.cast_domain.tiling_policy,
            TilingPolicy::BoundedFanout { .. }
        ));

        let cloned = mesh.clone();
        let ActorMeshRef::Data(cloned_data) = &cloned else {
            panic!("cloned data ref changed variant");
        };
        assert_eq!(cloned_data.cast_domain.id, cast_domain_id);
        assert!(Arc::ptr_eq(&data.monitor, &cloned_data.monitor));

        let slice_region = region
            .range("replicas", 1..2)
            .expect("rank 1 slice should exist");
        let slice = mesh.sliced(slice_region.clone());
        let ActorMeshRef::Data(slice_data) = &slice else {
            panic!("data slice changed variant");
        };
        assert_ne!(slice_data.cast_domain.id, cast_domain_id);
        assert!(Arc::ptr_eq(&data.monitor, &slice_data.monitor));
        assert_eq!(slice.id(), &id);
        assert_eq!(slice.region(), &slice_region);
        assert_eq!(slice.values().count(), 1);
        assert_eq!(slice.get(0).unwrap().actor_addr(), members[1].actor_addr());

        let encoded = serde_json::to_vec(&mesh).expect("data ref should serialize");
        let decoded: ActorMeshRef<testactor::TestActor> =
            serde_json::from_slice(&encoded).expect("data ref should deserialize");
        assert_eq!(decoded, mesh);
        assert_eq!(decoded.id(), &id);
        assert_eq!(decoded.region(), &region);
        assert_eq!(decoded.values().count(), 2);
        let ActorMeshRef::Data(decoded_data) = &decoded else {
            panic!("decoded data ref changed variant");
        };
        assert_eq!(decoded_data.cast_domain.id, cast_domain_id);
        assert!(!Arc::ptr_eq(&data.monitor, &decoded_data.monitor));

        assert!(matches!(
            ActorMeshRef::try_new_data(id.clone(), region.clone(), vec![members[0].clone()]),
            Err(crate::Error::InvalidRankCardinality {
                expected: 2,
                actual: 1,
            })
        ));
    }

    #[test]
    fn test_data_actor_mesh_slice_preserves_tiling_policy() {
        let region: Region = extent!(replicas = 2).into();
        let members = ValueMesh::new(
            region.clone(),
            vec![
                ActorRef::<testactor::TestActor>::attest(
                    ProcAddr::instance(ChannelAddr::Local(9000), "data").actor_addr("rank0"),
                ),
                ActorRef::<testactor::TestActor>::attest(
                    ProcAddr::instance(ChannelAddr::Local(9000), "data").actor_addr("rank1"),
                ),
            ],
        )
        .expect("member mesh should be valid");
        let data = DataActorMeshRef::with_cast_domain_config(
            ActorMeshId::instance(Label::new("data").unwrap()),
            members,
            CastDomainId::new(),
            TilingPolicy::BlockPartitioning,
            None,
        );
        let slice_region = region
            .range("replicas", 1..2)
            .expect("rank 1 slice should exist");

        let slice = data.sliced(slice_region.clone());

        assert!(matches!(
            slice.cast_domain.tiling_policy,
            TilingPolicy::BlockPartitioning
        ));
        assert_ne!(slice.cast_domain.id, data.cast_domain.id);
        assert_eq!(
            data.sliced(slice_region).cast_domain.id,
            slice.cast_domain.id,
            "equal slices should share a cast domain"
        );
        assert_ne!(
            data.sliced(region.range("replicas", 0..1).unwrap())
                .cast_domain
                .id,
            slice.cast_domain.id,
            "slices of different members should not share a cast domain"
        );
        assert_eq!(
            data.sliced(region).cast_domain.id,
            data.sliced(data.region().clone()).cast_domain.id,
            "full-region slices should share a cast domain"
        );
    }

    #[tokio::test]
    async fn test_data_monitor_released_with_last_ref() {
        let proc = Proc::isolated();
        let sender = proc.actor_instance::<()>("sender").unwrap();
        sender.instance.bind::<()>();
        let target = sender
            .instance
            .spawn_with_label("rank0", testactor::TestActor);
        let region: Region = extent!(replicas = 1).into();
        let mesh = ActorMeshRef::try_new_data(
            ActorMeshId::instance(Label::new("data").unwrap()),
            region.clone(),
            vec![target.bind::<testactor::TestActor>()],
        )
        .expect("data ref should be valid");
        let baseline = proc.all_instance_keys().len();

        for _ in 0..20 {
            let slice = mesh.sliced(region.clone());
            let ActorMeshRef::Data(data) = &slice else {
                panic!("data mesh has a monitor");
            };
            let monitor = data.shared_monitor(&sender.instance);
            let activation = monitor.activate(&sender.instance);
            tokio::task::yield_now().await;
            drop(activation);
        }
        let last_slice = mesh.sliced(region);
        drop(mesh);
        assert_eq!(
            proc.all_instance_keys().len(),
            baseline + 1,
            "the last slice still owns the shared monitor"
        );
        drop(last_slice);

        tokio::time::timeout(Duration::from_secs(10), async {
            while proc.all_instance_keys().len() > baseline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropping the last ref should release the shared monitor");
    }

    #[tokio::test]
    async fn test_data_overlapping_slices_share_mesh_monitor() {
        let proc = Proc::isolated();
        proc.spawn_bound_with_uid(
            hyperactor::Uid::singleton(Label::strip(hyperactor_cast::cast_actor::CAST_ACTOR_NAME)),
            hyperactor_cast::cast_actor::CastActor::default(),
        )
        .expect("isolated test proc should spawn its CastActor");
        let sender = proc.actor_instance::<()>("sender").unwrap();
        sender.instance.bind::<()>();
        let targets: Vec<_> = (0..3)
            .map(|rank| {
                sender
                    .instance
                    .spawn_with_label(&format!("rank{rank}"), testactor::TestActor)
            })
            .collect();
        let region: Region = extent!(replicas = 3).into();
        let mesh = DataActorMeshRef::try_new(
            ActorMeshId::instance(Label::new("data").unwrap()),
            region.clone(),
            targets
                .iter()
                .map(|target| target.bind::<testactor::TestActor>())
                .collect(),
        )
        .expect("data ref should be valid");
        let baseline = proc.all_instance_keys().len();

        let left = mesh.sliced(region.range("replicas", 0..2).unwrap());
        let right = mesh.sliced(region.range("replicas", 1..3).unwrap());
        let left_monitor = left.shared_monitor(&sender.instance);
        let right_monitor = right.shared_monitor(&sender.instance);
        let mesh_monitor = mesh.shared_monitor(&sender.instance);
        assert!(Arc::ptr_eq(
            &mesh_monitor,
            &mesh.clone().shared_monitor(&sender.instance)
        ));
        let _left_active = left_monitor.activate(&sender.instance);
        let _right_active = right_monitor.activate(&sender.instance);
        assert_eq!(
            proc.all_instance_keys().len(),
            baseline + 1,
            "one monitor actor watches the mesh and both slices"
        );

        tokio::time::timeout(Duration::from_secs(10), async {
            while (0..3).any(|rank| mesh_monitor.status(rank) == Some(ActorStatus::Unknown)) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a poll of both active slices should update every root rank");

        targets[1].drain_and_stop("rank complete").unwrap();
        let failure = tokio::time::timeout(
            Duration::from_secs(10),
            left.next_supervision_event(&sender.instance),
        )
        .await
        .expect("the left slice should observe its member's stop");
        assert_eq!(failure.crashed_ranks, vec![1]);
        let failure = tokio::time::timeout(
            Duration::from_secs(10),
            right.next_supervision_event(&sender.instance),
        )
        .await
        .expect("the right slice should observe its member's stop");
        assert_eq!(failure.crashed_ranks, vec![0]);
        let failure = tokio::time::timeout(Duration::from_secs(10), &*mesh_monitor)
            .await
            .expect("the dormant root view should observe its member's stop");
        assert_eq!(failure.crashed_ranks, vec![1]);
        assert!(matches!(
            mesh_monitor.status(1),
            Some(ActorStatus::Stopped(ref reason)) if reason == "rank complete"
        ));
        assert!(!mesh_monitor.status(0).unwrap().is_terminal());
    }

    #[tokio::test]
    async fn test_actor_mesh_ref_monitor_owns_status_and_guards_operations() {
        let proc = Proc::isolated();
        let sender = proc.actor_instance::<()>("sender").unwrap();
        sender.instance.bind::<()>();
        let target = sender
            .instance
            .spawn_with_label("rank0", testactor::TestActor);
        let region: Region = extent!(replicas = 1).into();
        let actor_ref: ActorRef<testactor::TestActor> = target.bind();
        let mesh = ActorMeshRef::try_new_data(
            ActorMeshId::instance(Label::new("data").unwrap()),
            region,
            vec![actor_ref.clone()],
        )
        .expect("data ref should be valid");
        let monitor = mesh.monitor(&sender.instance);
        let independent_monitor = mesh.monitor(&sender.instance);

        assert_eq!(monitor.status(0), Some(ActorStatus::Unknown));
        assert_eq!(independent_monitor.status(0), Some(ActorStatus::Unknown));
        assert_eq!(mesh.get(0).expect("rank 0 should exist"), &actor_ref);

        let observed = {
            let mut wait = std::pin::pin!(monitor.guard(std::future::pending::<()>()));
            tokio::select! {
                biased;
                failure = &mut wait => panic!("unexpected failure before stop: {failure:?}"),
                _ = tokio::task::yield_now() => {}
            }

            target
                .drain_and_stop("rank complete")
                .expect("target should accept stop");

            tokio::time::timeout(Duration::from_secs(10), wait)
                .await
                .expect("timed out waiting for monitored guard failure")
                .expect_err("pending operation should lose to rank failure")
        };
        let independently_observed = tokio::time::timeout(
            Duration::from_secs(10),
            independent_monitor.guard(std::future::pending::<()>()),
        )
        .await
        .expect("timed out waiting for independent monitor failure")
        .expect_err("pending operation should lose to rank failure");
        assert_eq!(observed.crashed_ranks, vec![0]);
        assert_eq!(independently_observed.crashed_ranks, vec![0]);
        assert!(matches!(
            observed.event.actor_status,
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));
        assert!(matches!(
            monitor.status(0).expect("rank 0 should remain monitored"),
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));

        let (port, _rx) = mailbox::open_port(&sender.instance);
        mesh.cast(&sender.instance, testactor::GetActorId(port.bind()))
            .expect("casting does not implicitly check monitor status");

        tokio::time::timeout(Duration::from_secs(5), target)
            .await
            .expect("timed out waiting for target to stop");

        mesh.cast(&sender.instance, ())
            .expect("casting to a stopped actor should still initiate delivery");
    }

    #[tokio::test]
    async fn test_actor_mesh_ref_lazy_materialization() {
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, false);
        // 1) Bring up procs and spawn actors.
        let instance = testing::instance();
        // Small mesh so the test runs fast, but > page_size so we
        // cross a boundary
        let mut hm = testing::host_mesh(2).await;
        let pm: ProcMesh = hm
            .spawn(instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let am: ActorMesh<testactor::TestActor> = pm.spawn(instance, "test", &()).await.unwrap();

        // 2) Build our ActorMeshRef with a tiny page size (2) to
        // force multiple pages:
        // page 0: ranks [0,1], page 1: [2,3], page 2: [4,5]
        let page_size = 2;
        let ActorMeshRef::Managed(managed) = am.deref() else {
            panic!("spawned actor mesh should be managed");
        };
        let amr: ActorMeshRef<testactor::TestActor> =
            ActorMeshRef::Managed(Box::new(super::ManagedActorMeshRef::with_page_size(
                am.id().clone(),
                managed.proc_mesh_id.clone(),
                page_size,
                None,
                Arc::clone(&managed.cast_domain.destinations),
            )));
        assert_eq!(amr.extent(), extent!(hosts = 2, gpus = 2));
        assert_eq!(amr.region().num_ranks(), 4);
        assert_eq!(amr.values().count(), 4);

        let encoded = serde_json::to_vec(&amr).expect("managed ref should serialize");
        let decoded: ActorMeshRef<testactor::TestActor> =
            serde_json::from_slice(&encoded).expect("managed ref should deserialize");
        assert!(matches!(&decoded, ActorMeshRef::Managed(_)));
        assert_eq!(decoded, amr);
        assert_eq!(decoded.region(), amr.region());
        assert_eq!(decoded.get(3), amr.get(3));

        // 3) Within-rank pointer stability (OnceLock caches &ActorRef)
        let p0_a = amr.get(0).expect("rank 0 exists") as *const _;
        let p0_b = amr.get(0).expect("rank 0 exists") as *const _;
        assert_eq!(p0_a, p0_b, "same rank should return same cached pointer");

        // 4) Same page, different rank (both materialize fine)
        let p1_a = amr.get(1).expect("rank 1 exists") as *const _;
        let p1_b = amr.get(1).expect("rank 1 exists") as *const _;
        assert_eq!(p1_a, p1_b, "same rank should return same cached pointer");
        // They're different ranks, so the pointers are different
        // (distinct OnceLocks in the page)
        assert_ne!(p0_a, p1_a, "different ranks have different cache slots");

        // 5) Cross a page boundary (rank 2 is in a different page than rank 0/1)
        let p2_a = amr.get(2).expect("rank 2 exists") as *const _;
        let p2_b = amr.get(2).expect("rank 2 exists") as *const _;
        assert_eq!(p2_a, p2_b, "same rank should return same cached pointer");
        assert_ne!(p0_a, p2_a, "different pages have different cache slots");

        // 6) Clone should drop the cache but keep identity (actor_id)
        let amr_clone = amr.clone();
        let orig_id_0 = amr.get(0).unwrap().actor_addr().clone();
        let clone_id_0 = amr_clone.get(0).unwrap().actor_addr().clone();
        assert_eq!(orig_id_0, clone_id_0, "clone preserves identity");
        let p0_clone = amr_clone.get(0).unwrap() as *const _;
        assert_ne!(
            p0_a, p0_clone,
            "cloned ActorMeshRef has a fresh cache (different pointer)"
        );

        // 7) Slicing preserves page_size and clears cache
        // (RankedSliceable::sliced)
        let sliced = amr.range("hosts", 0..2).expect("slice should be valid"); // leaves 4 ranks
        assert_eq!(sliced.region().num_ranks(), 4);
        assert!(
            sliced.get(0).is_some(),
            "RankedSliceable::sliced preserves a lazy cast-domain descriptor"
        );
        // First access materializes a new cache for the sliced view.
        let sp0_a = sliced.get(0).unwrap() as *const _;
        let sp0_b = sliced.get(0).unwrap() as *const _;
        assert_eq!(sp0_a, sp0_b, "sliced view has its own cache slot per rank");
        // Cross-page inside the slice too (page_size = 2 => pages are
        // [0..2), [2..4)).
        let sp2 = sliced.get(2).unwrap() as *const _;
        assert_ne!(sp0_a, sp2, "sliced view crosses its own page boundary");

        // 8) Hash/Eq ignore cache state; identical identity collapses
        // to one set entry.
        let mut set = HashSet::new();
        set.insert(amr.clone());
        set.insert(amr.clone());
        assert_eq!(set.len(), 1, "cache state must not affect Hash/Eq");

        // 9) As a sanity check, cast to ensure the refs are indeed
        // usable/live.
        let (port, mut rx) = mailbox::open_port(instance);
        // Send to rank 0 and rank 3 (extent 3x2 => at least 4 ranks
        // exist).
        amr.get(0)
            .expect("rank 0 exists")
            .post(instance, testactor::GetActorId(port.bind()));
        amr.get(3)
            .expect("rank 3 exists")
            .post(instance, testactor::GetActorId(port.bind()));
        let id_a = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for first reply")
            .expect("channel closed before first reply");
        let id_b = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for second reply")
            .expect("channel closed before second reply");
        assert_ne!(id_a, id_b, "two different ranks responded");

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn test_actor_mesh_slice_casts_only_to_slice_members() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(2).await;
        let pm: ProcMesh = hm
            .spawn(instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let actor_mesh: ActorMesh<testactor::TestActor> =
            pm.spawn(instance, "test", &()).await.unwrap();

        {
            let host1_region = actor_mesh
                .region()
                .range("hosts", 1..2)
                .expect("host slice should exist");
            let host1 = actor_mesh.sliced(host1_region);
            // This waits for one reply from every actor in the sliced mesh and
            // then asserts that no extra actors replied. Passing `None` does not
            // pin exact sequence numbers, but the destination handler still unwraps
            // `SEQ_INFO`, so the delivered cast must carry ordering metadata.
            testactor::assert_casting_correctness(&host1, instance, None).await;

            {
                let host1_gpu1_region = host1
                    .region()
                    .range("gpus", 1..2)
                    .expect("nested slice should exist");
                let host1_gpu1 = host1.sliced(host1_gpu1_region);
                testactor::assert_casting_correctness(&host1_gpu1, instance, None).await;
            }
        }

        let _ = hm.shutdown(instance).await;
    }

    async fn assert_slice_cast_points(
        actor_mesh: &ActorMeshRef<testactor::TestActor>,
        instance: &impl hyperactor::context::Actor,
    ) {
        let (port, mut rx) = mailbox::open_port(instance);
        actor_mesh
            .cast(
                instance,
                testactor::GetCastInfo {
                    cast_info: port.bind(),
                },
            )
            .unwrap();

        let mut expected: HashMap<_, _> = actor_mesh
            .values()
            .enumerate()
            .map(|(rank, actor_ref)| {
                (
                    actor_ref.actor_addr().clone(),
                    actor_mesh
                        .extent()
                        .point_of_rank(rank)
                        .expect("rank must be in-bounds for slice extent"),
                )
            })
            .collect();

        while !expected.is_empty() {
            let (point, actor_ref, _sender) =
                tokio::time::timeout(Duration::from_secs(3), rx.recv())
                    .await
                    .expect("timed out waiting for cast info")
                    .expect("channel closed before receiving cast info");
            let expected_point = expected
                .remove(actor_ref.actor_addr())
                .expect("received cast info from unexpected actor");
            assert_eq!(
                point, expected_point,
                "cast point should be computed from slice-local rank and shape"
            );
        }

        tokio::time::sleep(Duration::from_secs(1)).await;
        let result = rx.try_recv();
        assert!(result.as_ref().unwrap().is_none(), "got {result:?}");
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_actor_mesh_slice_cast_uses_slice_local_points() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(2).await;
        let pm: ProcMesh = hm
            .spawn(instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let actor_mesh: ActorMesh<testactor::TestActor> =
            pm.spawn(instance, "test", &()).await.unwrap();

        let host1_region = actor_mesh
            .region()
            .range("hosts", 1..2)
            .expect("host slice should exist");
        let host1 = actor_mesh.sliced(host1_region);
        assert_slice_cast_points(&host1, instance).await;

        let host1_gpu1_region = host1
            .region()
            .range("gpus", 1..2)
            .expect("nested slice should exist");
        let host1_gpu1 = host1.sliced(host1_gpu1_region);
        assert_slice_cast_points(&host1_gpu1, instance).await;

        let _ = hm.shutdown(instance).await;
    }

    /// The actor a supervision event is about. A data mesh owner receives the
    /// wrapper frames of the actor's local supervisor proxy, so this is the lost
    /// link's target or the innermost cause.
    fn failed_actor(event: &ActorSupervisionEvent) -> &ActorAddr {
        match &event.observation {
            Some(
                SupervisionObservation::LinkLost(target)
                | SupervisionObservation::ProcLinkLost(target),
            ) => &target.actor_id,
            _ => &event.caused_by().actor_id,
        }
    }

    #[async_timed_test(timeout_secs = 300)]
    async fn test_actor_states_with_panic() {
        hyperactor_telemetry::initialize_logging_for_test();

        let instance = testing::instance();
        let config = hyperactor_config::global::lock();
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let _actor_spawn = config.override_key(ACTOR_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(120),
        );

        // Listen for supervision events sent to the parent instance.
        let (supervision_port, mut supervision_receiver) =
            instance.open_port::<ActorSupervisionEvent>();
        let supervisor = supervision_port.bind();
        let num_replicas = 1;
        let mut hm = testing::host_mesh(num_replicas).await;
        let proc_mesh = hm
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();
        let child_name = ActorMeshId::instance(Label::new("child").unwrap());

        let actor_mesh: ActorMesh<testactor::WrapperActor> = proc_mesh
            .spawn(
                instance,
                "wrapper",
                &(proc_mesh.deref().clone(), supervisor, child_name.clone()),
            )
            .await
            .unwrap();

        // Trigger the supervision error.
        actor_mesh
            .cast(
                instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::Panic,
                    send_to_children: true,
                },
            )
            .unwrap();

        // The error will come back on two different pathways:
        // * on the ActorMeshRef stored in WrapperActor
        //   as an observable supervision event as a subscriber.
        // * on the owning actor (WrapperActor here) to be handled.
        // We test to ensure both have occurred.

        // First test the ActorMeshRef got the event.
        // Use a NextSupervisionFailure message to get the event from the wrapper
        // actor.
        let (failure_port, mut failure_receiver) = instance.open_port::<Option<MeshFailure>>();
        actor_mesh
            .cast(
                instance,
                testactor::NextSupervisionFailure(failure_port.bind()),
            )
            .unwrap();
        let failure = failure_receiver
            .recv()
            .await
            .unwrap()
            .expect("no supervision event found on ref from wrapper actor");
        assert_eq!(failure.actor_mesh_name, Some(child_name.to_string()));
        assert_eq!(failure.crashed_ranks, vec![0]);
        let check_event = |event: &ActorSupervisionEvent| {
            assert!(
                failed_actor(event)
                    .label()
                    .unwrap()
                    .as_str()
                    .starts_with(child_name.label().unwrap().as_str())
            );
            let cause = event.caused_by();
            if let ActorStatus::Failed(ActorErrorKind::Generic(msg)) = &cause.actor_status {
                assert!(msg.contains("panic"), "{}", msg);
                assert!(msg.contains("for testing"), "{}", msg);
            } else {
                panic!("actor status is not failed: {}", cause.actor_status);
            }
        };
        check_event(&failure.event);

        // Wait for a supervision event to reach the wrapper actor.
        for _ in 0..num_replicas {
            let event = tokio::time::timeout(Duration::from_secs(20), supervision_receiver.recv())
                .await
                .expect("timeout")
                .unwrap();
            assert_eq!(event.labels.get(ACTOR_MESH_ID), Some(child_name.clone()));
            assert_eq!(event.labels.get(CAST_POINT).unwrap().rank(), 0);
            check_event(&event);
        }

        // The failed child does not prevent new spawns on the same proc.
        let after_failure: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn(instance, "after_failure", &())
            .await
            .expect("a proc with a failed actor should accept new spawns");
        let (port, mut rx) = mailbox::open_port(instance);
        after_failure
            .get(0)
            .expect("rank 0 exists")
            .post(instance, testactor::GetActorId(port.bind()));
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("timed out waiting for the new actor to reply")
            .expect("channel closed before the new actor replied");

        let _ = hm.shutdown(instance).await;
    }

    #[assert_no_process_leak]
    #[async_timed_test(timeout_secs = 300)]
    async fn test_actor_states_with_process_exit() {
        hyperactor_telemetry::initialize_logging_for_test();

        let config = hyperactor_config::global::lock();
        let _detection = config.override_key(
            crate::proc_mesh::DATA_SUPERVISION_TIMEOUT,
            Duration::from_secs(2),
        );
        let _poll = config.override_key(SUPERVISION_POLL_FREQUENCY, Duration::from_secs(1));
        let _guard = config.override_key(GET_ACTOR_STATE_MAX_IDLE, Duration::from_secs(1));
        let _proc_guard = config.override_key(GET_PROC_STATE_MAX_IDLE, Duration::from_secs(1));
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(120),
        );

        let instance = testing::instance();
        // Listen for supervision events sent to the parent instance.
        let (supervision_port, mut supervision_receiver) =
            instance.open_port::<ActorSupervisionEvent>();
        let supervisor = supervision_port.bind();
        let num_replicas = 1;
        let mut hm = testing::host_mesh(num_replicas).await;
        let proc_mesh = hm
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();
        let mut second_hm = testing::host_mesh(num_replicas).await;
        let second_proc_mesh = second_hm
            .spawn(instance, "test2", Extent::unity(), None, None)
            .await
            .unwrap();
        let child_name = ActorMeshId::instance(Label::new("child").unwrap());

        let actor_mesh: ActorMesh<testactor::WrapperActor> = proc_mesh
            .spawn(
                instance,
                "wrapper",
                &(
                    // Need a second set of proc meshes for the inner test actor, so the
                    // WrapperActor is still alive and gets the message.
                    second_proc_mesh.deref().clone(),
                    supervisor,
                    child_name.clone(),
                ),
            )
            .await
            .unwrap();

        actor_mesh
            .cast(
                instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::ProcessExit(1),
                    send_to_children: true,
                },
            )
            .unwrap();

        // Same drill as for panic, except this one is for process exit.
        let (failure_port, mut failure_receiver) = instance.open_port::<Option<MeshFailure>>();
        actor_mesh
            .cast(
                instance,
                testactor::NextSupervisionFailure(failure_port.bind()),
            )
            .unwrap();
        let failure = failure_receiver
            .recv()
            .await
            .unwrap()
            .expect("no supervision event found on ref from wrapper actor");

        assert_eq!(failure.actor_mesh_name, Some(child_name.to_string()));
        assert_eq!(failure.crashed_ranks, vec![0]);
        let check_event = |event: &ActorSupervisionEvent| {
            assert!(
                failed_actor(event)
                    .label()
                    .unwrap()
                    .as_str()
                    .starts_with(child_name.label().unwrap().as_str())
            );
            let cause = event.caused_by();
            let (message, failure) = typed_proc_failure(&cause.actor_status);
            assert!(message.contains("exited with non-zero code 1"), "{message}");
            assert_eq!(
                failure,
                ProcFailure::Exited {
                    code: 1,
                    stderr_tail: vec![],
                },
            );
        };
        check_event(&failure.event);

        // Wait for a supervision event to occur on these actors.
        for _ in 0..num_replicas {
            let event = tokio::time::timeout(Duration::from_secs(20), supervision_receiver.recv())
                .await
                .expect("timeout")
                .unwrap();
            assert_eq!(event.labels.get(ACTOR_MESH_ID), Some(child_name.clone()));
            assert_eq!(event.labels.get(CAST_POINT).unwrap().rank(), 0);
            check_event(&event);
        }

        let _ = second_hm.shutdown(instance).await;
        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 300)]
    async fn test_actor_states_on_sliced_mesh() {
        hyperactor_telemetry::initialize_logging_for_test();

        let instance = testing::instance();
        // Listen for supervision events sent to the parent instance.
        let (supervision_port, mut supervision_receiver) =
            instance.open_port::<ActorSupervisionEvent>();
        let supervisor = supervision_port.bind();
        let (mut hm, _actor_mesh, sliced, sliced_replicas, child_name) = {
            let config = hyperactor_config::global::lock();
            let _mode = config.override_key(USE_DIRECT_SPAWN, false);
            let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
            let _actor_spawn = config.override_key(ACTOR_SPAWN_MAX_IDLE, Duration::from_secs(120));
            let _host_spawn = config.override_key(
                hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
                Duration::from_secs(120),
            );
            let num_replicas = 2;
            let hm = testing::host_mesh(num_replicas).await;
            let proc_mesh = hm
                .spawn(instance, "test", Extent::unity(), None, None)
                .await
                .unwrap();
            let child_name = ActorMeshId::instance(Label::new("child").unwrap());

            // Need to use a wrapper as there's no way to customize the handler for MeshFailure
            // on the client instance. The client would just panic with the message.
            let actor_mesh: ActorMesh<testactor::WrapperActor> = proc_mesh
                .spawn(
                    instance,
                    "wrapper",
                    &(proc_mesh.deref().clone(), supervisor, child_name.clone()),
                )
                .await
                .unwrap();
            let sliced = actor_mesh
                .range("hosts", 1..2)
                .expect("slice should be valid");
            let sliced_replicas = sliced.region().num_ranks();
            (hm, actor_mesh, sliced, sliced_replicas, child_name)
        };

        // TODO: check that independent slice refs don't get the supervision event.
        sliced
            .cast(
                instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::Panic,
                    send_to_children: true,
                },
            )
            .unwrap();

        for _ in 0..sliced_replicas {
            let supervision_message =
                tokio::time::timeout(Duration::from_secs(20), supervision_receiver.recv())
                    .await
                    .expect("timeout")
                    .unwrap();
            let event = supervision_message;
            assert!(
                event
                    .actor_id
                    .label()
                    .unwrap()
                    .as_str()
                    .starts_with(child_name.label().unwrap().as_str())
            );
            if let ActorStatus::Failed(ActorErrorKind::Generic(msg)) = &event.actor_status {
                assert!(msg.contains("panic"));
                assert!(msg.contains("for testing"));
            } else {
                panic!("actor status is not failed: {}", event.actor_status);
            }
        }

        let _ = hm.shutdown(instance).await;
    }

    /// Streamed supervision over a renumbered slice must attribute a failure to
    /// the actor's rank in *that* view, not its first-creation rank. The child
    /// singleton is first created over the whole (so the shared proc, gpu 1, has
    /// `create_rank` 1), then observed by a controller over the slice (gpu 1 ->
    /// rank 0). A streamed failure at slice rank 0 must reach the owner attributed
    /// to rank 0 even though its payload retains `create_rank` 1.
    ///
    /// The whole-view child is spawned controllerless and kept alive through the
    /// assertion. The test posts the streamed update directly to the slice
    /// controller so polling cannot mask an incorrect streamed attribution.
    #[async_timed_test(timeout_secs = 30)]
    #[cfg(fbcode_build)]
    async fn test_streamed_supervision_uses_current_view_rank() {
        let instance = testing::instance();
        let (supervision_port, mut supervision_receiver) = instance.open_port::<MeshFailure>();
        let supervisor = supervision_port.bind();

        let mut hm = local_host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let whole = proc_mesh.deref().clone();
        // gpu 1 is rank 1 in the whole and rank 0 in this slice.
        let slice = proc_mesh.range("gpus", 1..2).unwrap();

        // One singleton id shared by the whole-view actor and slice controller.
        let child_id = ActorMeshId::singleton(Label::strip("svc_sup"));

        // Pre-create the child over the whole, controllerless so no whole-view
        // controller also reports the panic; gpu 1's child gets create_rank 1.
        // Keep it alive through the assertion so the shared actor persists.
        let _whole_child: ActorMesh<testactor::TestActor> = whole
            .spawn_with_name(instance, child_id.clone(), &(), None, true)
            .await
            .unwrap();

        let child_slice_region = _whole_child
            .region()
            .range("gpus", 1..2)
            .expect("child slice should exist");
        let child_slice = _whole_child.sliced(child_slice_region);

        let (stream_port, mut stream_rx) =
            instance.open_port::<resource::RankedState<ActorState>>();
        slice
            .agent_mesh()
            .cast(
                instance,
                resource::StreamState::<ActorState> {
                    id: child_id.resource_id().clone(),
                    subscriber_rank: resource::Rank::default(),
                    subscriber: stream_port.bind(),
                },
            )
            .unwrap();
        let streamed = tokio::time::timeout(Duration::from_secs(10), stream_rx.recv())
            .await
            .expect("no initial streamed state before timeout")
            .unwrap();
        assert_eq!(streamed.rank.unwrap(), 0);
        assert_eq!(
            streamed
                .state
                .state
                .as_ref()
                .expect("running actor should carry ActorState")
                .create_rank,
            1,
        );

        let controller: ActorMeshController<testactor::TestActor> = ActorMeshController::new(
            ActorMeshControlPlane::new(child_slice.clone(), slice),
            Some("svc_sup".to_string()),
            Some(supervisor),
            crate::StatusMesh::from_single(child_slice.region().clone(), resource::Status::Running),
        );
        let controller_handle = instance.spawn_with_label("stream_rank_controller", controller);
        controller_handle
            .status()
            .wait_for(|status| matches!(status, ActorStatus::Idle))
            .await
            .unwrap();
        let controller: ActorRef<ActorMeshController<testactor::TestActor>> =
            controller_handle.bind();

        let actor_id = child_slice
            .get(0)
            .expect("slice actor should exist")
            .actor_addr()
            .clone();
        let event = ActorSupervisionEvent::new(
            actor_id.clone(),
            None,
            ActorStatus::generic_failure("streamed test failure"),
            None,
        );
        controller.post(
            instance,
            resource::RankedState {
                rank: resource::Rank::new(0),
                state: resource::State {
                    id: child_id.resource_id().clone(),
                    status: resource::Status::Failed("streamed test failure".to_string()),
                    state: Some(ActorState {
                        actor_id,
                        create_rank: 1,
                        supervision_events: vec![event],
                    }),
                    generation: u64::MAX,
                    timestamp: std::time::SystemTime::now(),
                },
            },
        );

        let failure = tokio::time::timeout(Duration::from_secs(10), supervision_receiver.recv())
            .await
            .expect("no supervision failure delivered before timeout")
            .unwrap();
        assert_eq!(
            failure.crashed_ranks,
            vec![0],
            "failure attributed to slice-local rank 0: {failure:?}",
        );
        assert!(
            failure
                .actor_mesh_name
                .as_deref()
                .is_some_and(|name| name.contains("svc_sup")),
            "failure names the child mesh: {:?}",
            failure.actor_mesh_name,
        );

        controller_handle.stop("test complete").unwrap();
        controller_handle
            .status()
            .wait_for(ActorStatus::is_terminal)
            .await
            .unwrap();

        let _ = hm.shutdown(instance).await;
    }

    async fn execute_cast(config: &hyperactor_config::global::ConfigLock) {
        let _guard = config.override_key(crate::bootstrap::MESH_BOOTSTRAP_ENABLE_PDEATHSIG, false);
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();
        let mut host_mesh = testing::host_mesh(2).await;
        let proc_mesh = host_mesh
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();
        let actor_mesh: ActorMesh<testactor::TestActor> =
            proc_mesh.spawn(instance, "test", &()).await.unwrap();

        let (cast_info, mut cast_info_rx) = instance.mailbox().open_port();
        actor_mesh
            .cast(
                instance,
                testactor::GetCastInfo {
                    cast_info: cast_info.bind(),
                },
            )
            .unwrap();

        let mut point_to_actor: HashSet<_> = ndslice::ViewExt::iter(actor_mesh.deref()).collect();
        while !point_to_actor.is_empty() {
            let (point, origin_actor_ref, sender_actor_id) = cast_info_rx.recv().await.unwrap();
            let key = (point, origin_actor_ref);
            assert!(
                point_to_actor.remove(&key),
                "key {:?} not present or removed twice",
                key
            );
            assert_eq!(&sender_actor_id, instance.self_addr());
        }

        let _ = host_mesh.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 60)]
    async fn test_sliced_actor_mesh_cast_v1_reaches_slice_members() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(crate::bootstrap::MESH_BOOTSTRAP_ENABLE_PDEATHSIG, false);
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();
        let mut host_mesh = testing::host_mesh(2).await;
        let proc_mesh = host_mesh
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();
        let root_actor_mesh: ActorMesh<testactor::TestActor> =
            proc_mesh.spawn(instance, "test", &()).await.unwrap();

        // Cast through a sliced mesh — `cast` still means all, but all is
        // scoped to the immutable sliced region.
        let actor_mesh = root_actor_mesh.sliced(Region::new(
            vec!["rank".to_string()],
            Slice::new(0, vec![1], vec![1]).unwrap(),
        ));
        let (cast_info, mut cast_info_rx) = instance.mailbox().open_port();
        actor_mesh
            .cast(
                instance,
                testactor::GetCastInfo {
                    cast_info: cast_info.bind(),
                },
            )
            .unwrap();

        let (point, _actor_ref, _sender) = cast_info_rx.recv().await.unwrap();
        let received_ranks = HashSet::from([point.rank()]);
        assert_eq!(received_ranks, HashSet::from([0]));

        // Also cast the root mesh — all ranks should be reached via V1.
        let (cast_info2, mut cast_info_rx2) = instance.mailbox().open_port();
        root_actor_mesh
            .cast(
                instance,
                testactor::GetCastInfo {
                    cast_info: cast_info2.bind(),
                },
            )
            .unwrap();

        let mut all_ranks: HashSet<usize> = HashSet::new();
        for _ in 0..2 {
            let (point, _actor_ref, _sender) = cast_info_rx2.recv().await.unwrap();
            all_ranks.insert(point.rank());
        }
        assert_eq!(all_ranks, HashSet::from([0, 1]));

        let _ = host_mesh.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_singleton_cast_splits_reply_without_materializing_domain() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(testactor::TestActor);
        let actor = handle.bind::<testactor::TestActor>();
        let region: Region = extent!(rank = 1).into();
        let meshes = [
            ActorMeshRef::try_new_data(
                ActorMeshId::singleton(Label::strip("data")),
                region.clone(),
                vec![actor.clone()],
            )
            .unwrap(),
            ActorMeshRef::new_managed(
                ActorMeshId::singleton(Label::strip("managed")),
                None,
                region.clone(),
                None,
                Arc::new(ValueMesh::new(region, vec![actor.actor_addr().clone()]).unwrap()),
            ),
        ];

        for mesh in meshes {
            let (reply, mut receiver) = client.open_port();
            let reply = reply.bind();
            mesh.cast(
                &client,
                testactor::GetResourceRank {
                    rank: resource::Rank::default(),
                    reply: reply.clone(),
                },
            )
            .unwrap();

            let (point, rank) = receiver.recv().await.unwrap();
            assert_eq!(point, mesh.extent().point_of_rank(0).unwrap());
            assert_eq!(rank, Some(0));
            assert_eq!(
                client.instance().sequencer().last_sent(reply.port_addr()),
                Some(1),
                "the caller's split port should forward the reply"
            );

            let domain = match &mesh {
                ActorMeshRef::Managed(mesh) => &mesh.cast_domain,
                ActorMeshRef::Data(mesh) => &mesh.cast_domain,
            };
            assert!(matches!(
                domain.cast_domain.entry(&client),
                hyperactor::actor_local::Entry::Vacant(_)
            ));
        }
    }

    #[async_timed_test(timeout_secs = 60)]
    async fn test_cast_domain_stamps_resource_rank_binding() {
        let client_proc = hyperactor::proc::Proc::direct(
            hyperactor::channel::ChannelTransport::Unix.any(),
            "client_proc".into(),
        )
        .unwrap();

        let client = client_proc.client("client");

        let mut procs = Vec::new();

        let members = (0..2)
            .map(|rank| {
                let proc = hyperactor::proc::Proc::direct(
                    hyperactor::channel::ChannelTransport::Unix.any(),
                    format!("proc_{rank}"),
                )
                .unwrap();

                let cast_handle = proc
                    .spawn_with_uid(
                        hyperactor::Uid::singleton(Label::strip("cast")),
                        hyperactor_cast::cast_actor::CastActor::default(),
                    )
                    .unwrap();

                let _: hyperactor::ActorRef<hyperactor_cast::cast_actor::CastActor> =
                    cast_handle.bind();

                let receiver_handle = proc
                    .spawn_with_uid(
                        hyperactor::Uid::singleton(Label::strip("receiver")),
                        testactor::TestActor,
                    )
                    .unwrap();

                let _: hyperactor::ActorRef<testactor::TestActor> = receiver_handle.bind();

                let actor_addr =
                    hyperactor::ActorAddr::root(proc.proc_addr().clone(), Label::strip("receiver"));

                procs.push(proc);

                (rank, actor_addr)
            })
            .collect::<HashMap<_, _>>();

        let region = Region::from(ndslice::shape!(rank = 2));
        let destinations = CastDestination::mesh(
            region.clone(),
            (0..2).map(|rank| members[&rank].clone()).collect(),
        )
        .unwrap();
        let tiling_policy = hyperactor_cast::cast_actor::TilingPolicy::BlockPartitioning;
        let cast_domain = super::ActorMeshCastDomain::with_config(
            hyperactor_cast::cast_actor::CastDomainId::new(),
            Arc::new(destinations),
            tiling_policy,
        );
        let nodes = cast_domain.cast_node_mesh().unwrap();
        let cast_domain = cast_domain
            .id
            .clone()
            .materialize(
                &client,
                Arc::new(nodes),
                tiling_policy,
                hyperactor_config::Flattrs::new(),
            )
            .unwrap();

        let (rank_port, mut rank_rx) = client.mailbox().open_port();

        cast_domain
            .cast(
                &client,
                hyperactor_config::Flattrs::new(),
                testactor::GetResourceRank {
                    rank: crate::resource::Rank::default(),
                    reply: rank_port.bind(),
                },
            )
            .unwrap();

        let mut received_ranks = HashSet::new();

        for _ in 0..2 {
            let (_point, rank) = rank_rx.recv().await.unwrap();

            received_ranks.insert(rank);
        }

        assert_eq!(received_ranks, HashSet::from([Some(0), Some(1)]));
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_cast() {
        let config = hyperactor_config::global::lock();
        execute_cast(&config).await;
    }

    /// Test that undeliverable messages are properly returned to the
    /// sender when communication to a proc is broken.
    ///
    /// This is the V1 version of the test from
    /// hyperactor_multiprocess/src/proc_actor.rs::test_undeliverable_message_return.
    #[assert_no_process_leak]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_undeliverable_message_return() {
        use hyperactor::mailbox::MessageEnvelope;
        use hyperactor::mailbox::Undeliverable;
        use hyperactor::testing::pingpong::PingPongActor;
        use hyperactor::testing::pingpong::PingPongMessage;

        hyperactor_telemetry::initialize_logging_for_test();

        let instance = testing::instance();

        // Create a proc mesh with 2 hosts.
        let (mut hm, proc_mesh) = {
            let config = hyperactor_config::global::lock();
            let _proc_spawn_guard =
                config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
            let _host_spawn_guard = config.override_key(
                hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
                Duration::from_secs(60),
            );
            let hm = testing::host_mesh(2).await;
            let proc_mesh = hm
                .spawn(instance, "test", Extent::unity(), None, None)
                .await
                .unwrap();
            (hm, proc_mesh)
        };

        // Set up undeliverable message port for collecting undeliverables
        let (undeliverable_port, mut undeliverable_rx) =
            instance.open_port::<Undeliverable<MessageEnvelope>>();

        // Spawn actors individually on each host by spawning separate actor meshes
        // with specific proc selections.
        let ping_proc_mesh = proc_mesh.range("hosts", 0..1).unwrap();
        let pong_proc_mesh = proc_mesh.range("hosts", 1..2).unwrap();

        let ping_mesh: ActorMesh<PingPongActor> = ping_proc_mesh
            .spawn(
                instance,
                "ping",
                &(Some(undeliverable_port.bind()), None, None),
            )
            .await
            .unwrap();

        let mut pong_mesh: ActorMesh<PingPongActor> = pong_proc_mesh
            .spawn(instance, "pong", &(None, None, None))
            .await
            .unwrap();

        // Get individual actor refs
        let ping_handle = ping_mesh.values().next().unwrap();
        let pong_handle = pong_mesh.values().next().unwrap();

        // Verify ping-pong works initially
        let (done_tx, done_rx) = instance.open_once_port();
        ping_handle.post(
            instance,
            PingPongMessage(2, pong_handle.clone(), done_tx.bind()),
        );
        assert!(
            done_rx.recv().await.unwrap(),
            "Initial ping-pong should work"
        );

        // Now stop the pong actor mesh to break communication
        pong_mesh.stop(instance, "test stop".to_string()).unwrap();
        pong_mesh.wait_for_terminal(instance).await.unwrap();

        // Give it a moment to fully stop
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Set message delivery timeout for faster test
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            hyperactor::config::MESSAGE_DELIVERY_TIMEOUT,
            std::time::Duration::from_secs(5),
        );

        // Send multiple messages that will all fail to be delivered
        let n = 100usize;
        for i in 1..=n {
            let ttl = 66 + i as u64; // Avoid ttl = 66 (which would cause other test behavior)
            let (once_tx, _once_rx) = instance.open_once_port();
            ping_handle.post(
                instance,
                PingPongMessage(ttl, pong_handle.clone(), once_tx.bind()),
            );
        }

        // Collect all undeliverable messages.
        // The fact that we successfully collect them proves the ping actor
        // is still running and handling undeliverables correctly (not crashing).
        let mut count = 0;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while count < n && tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_secs(1), undeliverable_rx.recv())
                .await
            {
                Ok(Ok(Undeliverable::Returned(envelope))) => {
                    let _: PingPongMessage = envelope.deserialized().unwrap();
                    count += 1;
                }
                Ok(Ok(Undeliverable::Report(_))) => break,
                Ok(Err(_)) => break, // Channel closed
                Err(_) => break,     // Timeout
            }
        }

        assert_eq!(
            count, n,
            "Expected {} undeliverable messages, got {}",
            n, count
        );

        let _ = hm.shutdown(instance).await;
    }

    /// Test that `stop()` returns bounded by `ACTOR_SPAWN_MAX_IDLE` even
    /// when actors are stuck inside a handler and never observe the
    /// `DrainAndStop` signal. The controller's `Stop` handler awaits
    /// the underlying ProcAgent wait, which waits up to `ACTOR_SPAWN_MAX_IDLE`
    /// for ProcAgents to report `Stopped`; when that idle window elapses it
    /// stamps `Status::Timeout` into the controller's health state, and the
    /// subsequent `GetState` reads that back. The actors' tokio tasks
    /// continue running in the background: no code path in the mesh layer
    /// forcibly aborts them via `JoinHandle::abort()`.
    #[async_timed_test(timeout_secs = 30)]
    async fn test_actor_mesh_stop_timeout() {
        hyperactor_telemetry::initialize_logging_for_test();

        // `ACTOR_SPAWN_MAX_IDLE` bounds how long the controller's Stop
        // handler waits for ProcAgents to report `Stopped`. Shorten it
        // from 30s to 1s so the test finishes quickly.
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, false);
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();

        // Create proc mesh with 2 procs
        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();

        // Spawn SleepActors across the mesh that will block longer
        // than timeout
        let mut sleep_mesh: ActorMesh<testactor::SleepActor> =
            proc_mesh.spawn(instance, "sleepers", &()).await.unwrap();
        let _guard = config.override_key(ACTOR_SPAWN_MAX_IDLE, std::time::Duration::from_secs(1));

        // Send each actor a message to sleep for 5 seconds. `Instance::run`
        // only polls the signal receiver at message boundaries, so
        // `DrainAndStop` will sit queued in the signal mailbox until this
        // handler completes. Nothing forcibly aborts it.
        for actor_ref in sleep_mesh.values() {
            actor_ref.post(instance, std::time::Duration::from_secs(5));
        }

        // Give actors time to start sleeping
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Count how many actors we spawned (for verification later)
        let expected_actors = sleep_mesh.values().count();

        // Now stop the mesh. The controller's Stop handler will give up on
        // waiting for `Stopped` after ACTOR_SPAWN_MAX_IDLE and mark the
        // ranks as `Status::Timeout`. Time this operation to confirm we
        // return on that budget rather than waiting the full 5s sleep.
        let stop_start = tokio::time::Instant::now();
        let result = async {
            sleep_mesh.stop(instance, "test stop".to_string())?;
            sleep_mesh.wait_for_terminal(instance).await
        }
        .await;
        let stop_duration = tokio::time::Instant::now().duration_since(stop_start);

        // `stop()` returns `Ok(())` because `is_terminating()` accepts
        // `Status::Timeout`. We still check the duration below to confirm
        // the timeout path (not a natural graceful stop) produced this.
        match result {
            Ok(_) => {
                tracing::info!(
                    "stop returned Ok for {} actors; their tokio tasks \
                     may still be running until their handler yields",
                    expected_actors
                );
            }
            Err(ref e) => {
                let err_str = format!("{:?}", e);
                assert!(
                    err_str.contains("Timeout"),
                    "Expected Timeout error, got: {:?}",
                    e
                );
            }
        }

        // Verify that stop returned on the ACTOR_SPAWN_MAX_IDLE budget
        // (~1s) rather than the full 5s sleep. This confirms we hit the
        // controller's idle timeout while querying for `Stopped` — not
        // that the actors were actually aborted; they weren't.
        assert!(
            stop_duration < std::time::Duration::from_millis(4500),
            "Stop took {:?}, expected < 4.5s (controller should have given up waiting for Stopped)",
            stop_duration
        );
        assert!(
            stop_duration >= std::time::Duration::from_millis(900),
            "Stop took {:?}, expected >= 900ms (should have waited for the 1s idle timeout)",
            stop_duration
        );

        let _ = hm.shutdown(instance).await;
    }

    /// Test that actors stop gracefully when they respond to stop
    /// signals within the timeout. Complementary to
    /// test_actor_mesh_stop_timeout which tests abort behavior. V1
    /// equivalent of
    /// hyperactor_multiprocess/src/proc_actor.rs::test_stop
    #[async_timed_test(timeout_secs = 60)]
    async fn test_actor_mesh_stop_graceful() {
        hyperactor_telemetry::initialize_logging_for_test();

        let config = hyperactor_config::global::lock();
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();

        // Create proc mesh with 2 procs
        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();

        // Spawn TestActors - these stop cleanly (no blocking
        // operations)
        let mut actor_mesh: ActorMesh<testactor::TestActor> =
            proc_mesh.spawn(instance, "test_actors", &()).await.unwrap();

        // Cloned mesh will still have its controller, even if the owned mesh
        // causes a stop.
        let mesh_ref = actor_mesh.deref().clone();

        let expected_actors = actor_mesh.values().count();
        assert!(expected_actors > 0, "Should have spawned some actors");

        // Time the stop operation
        let stop_start = tokio::time::Instant::now();
        let result = async {
            actor_mesh.stop(instance, "test stop".to_string())?;
            actor_mesh.wait_for_terminal(instance).await
        }
        .await;
        let stop_duration = tokio::time::Instant::now().duration_since(stop_start);

        // Graceful stop should succeed (return Ok)
        assert!(
            result.is_ok(),
            "Stop should succeed for responsive actors, got: {:?}",
            result.err()
        );

        // Verify stop completed quickly (< 2 seconds). Responsive
        // actors should stop almost immediately, not wait for
        // timeout.
        assert!(
            stop_duration < std::time::Duration::from_secs(5),
            "Graceful stop took {:?}, expected < 5s (actors should stop quickly)",
            stop_duration
        );

        tracing::info!(
            "Successfully stopped {} actors in {:?}",
            expected_actors,
            stop_duration
        );

        // Check that the next returned supervision event is a Stopped event.
        // Note that Ref meshes get Stopped events, and Owned meshes do not,
        // because only the owner can stop them anyway.
        // Each owned mesh has an implicit ref mesh though, so that is what we
        // test here.
        let next_event = actor_mesh.next_supervision_event(instance).await.unwrap();
        let mesh_id = mesh_ref.id();
        assert_eq!(next_event.actor_mesh_name, Some(mesh_id.to_string()));
        assert!(matches!(
            next_event.event.actor_status,
            ActorStatus::Stopped(_)
        ));
        // Check that a cloned Ref from earlier gets the same event. Every clone
        // should get the same event, even if it's not a subscriber.
        let next_event = mesh_ref.next_supervision_event(instance).await.unwrap();
        assert_eq!(next_event.actor_mesh_name, Some(mesh_id.to_string()));
        assert!(matches!(
            next_event.event.actor_status,
            ActorStatus::Stopped(_)
        ));

        let _ = hm.shutdown(instance).await;
    }
}
