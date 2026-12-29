/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! ## Actor mesh invariants (AM-*)
//!
//! - **AM-1 (dense refs):** Every `ActorMeshRef` stores exactly one actor ref
//!   per rank of its `Region` in a `ValueMesh`.
//! - **AM-2 (slice materialization):** `RankedSliceable::sliced` has no
//!   caller context, so it carries only a raw cast-domain descriptor. The first
//!   cast through that ref materializes the descriptor with the caller context
//!   before sending the cast message, sequencing setup and delivery on the same
//!   sender stream.
//! - **AM-3 (explicit direct monitoring):** Each call to
//!   `ActorMeshRef::monitor` creates an independent direct actor monitor.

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
use hyperactor::ProcAddr;
use hyperactor::RemoteEndpoint as _;
use hyperactor::RemoteHandles;
use hyperactor::RemoteMessage;
use hyperactor::RemoteSpawn;
use hyperactor::StatusMessage;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::Referable;
use hyperactor::context;
use hyperactor::mailbox::headers::TELEMETRY_CORRELATION_ID;
use hyperactor::monitor::MonitorFailure;
use hyperactor_cast::TilingPolicy;
use hyperactor_cast::cast_actor::CastActor;
use hyperactor_cast::cast_actor::CastDestination;
use hyperactor_cast::cast_actor::CastDomainId;
use hyperactor_cast::cast_actor::CastDomainRef;
use hyperactor_cast::cast_actor::CastNode;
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
use crate::ValueMesh;
use crate::casting;
use crate::casting::CAST_POINT;
use crate::config::MAX_CAST_FANOUT;
use crate::mesh_id::ActorMeshId;
use crate::monitor::MeshMonitor;
use crate::monitor::SharedMeshMonitor;
use crate::monitor::monitored_actors;
use crate::proc_mesh::data_mesh_supervision;
use crate::proc_mesh::telemetry_data_actor_mesh_id;
use crate::resource;
use crate::supervision::MeshFailure;

/// An ActorMesh is a collection of ranked A-typed actors: the lifecycle owner
/// over an [`ActorMeshRef`], together with each rank's local supervisor
/// handle.
///
/// The mesh is spawned through actor spawners (see [`ActorMeshRef::spawn`]).
/// It is usable as soon as it is constructed: each proc queues messages for its actor until the actor
/// starts. Clones share the stop fence, so [`ActorMesh::stop`] is one-shot
/// across owner clones.
pub struct ActorMesh<A: Referable> {
    current_ref: ActorMeshRef<A>,
    stop_handles: Vec<ActorMeshStopHandle>,
    stop_requested: Arc<OnceCell<()>>,
    /// Set once every rank has started; see [`ActorMesh::wait_started`].
    started: Arc<OnceCell<()>>,
}

/// The local lifecycle handle for one spawner-backed rank.
pub(crate) type ActorMeshStopHandle = AnyActorHandle;

/// Names a spawned mesh's actors in supervision events synthesized on the
/// owner's side: by the supervision display name and each actor's point in the
/// region it was spawned over.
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

impl<A: Referable> ActorMesh<A> {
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
        let current_ref = ActorMeshRef::try_new(id, region, members)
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
    /// [`ActorMesh::wait_for_terminal`] to wait.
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
        self.current_ref.clone()
    }
}

fn stop_actor_handles(handles: &[ActorMeshStopHandle], reason: &str) {
    for handle in handles {
        let _ = handle.stop(reason);
    }
}

impl<A: Referable> fmt::Debug for ActorMesh<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorMesh")
            .field("current_ref", &self.current_ref)
            .finish_non_exhaustive()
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
        write!(f, "{:?}", self.current_ref)
    }
}

impl<A: Referable> Deref for ActorMesh<A> {
    type Target = ActorMeshRef<A>;

    fn deref(&self) -> &Self::Target {
        &self.current_ref
    }
}

impl<A: Referable> Clone for ActorMesh<A> {
    fn clone(&self) -> Self {
        Self {
            current_ref: self.current_ref.clone(),
            stop_handles: self.stop_handles.clone(),
            stop_requested: Arc::clone(&self.stop_requested),
            started: Arc::clone(&self.started),
        }
    }
}

impl<A: Referable> Drop for ActorMesh<A> {
    fn drop(&mut self) {
        tracing::info!(
            name = "ActorMeshStatus",
            actor_name = %self.current_ref.id(),
            status = "Dropped",
        );
    }
}

impl ActorMeshRef<SpawnActor> {
    /// Spawn one actor per spawner rank, all identified by `actor_mesh_id`.
    /// `supervision_display_name` names the actors in supervision events; it
    /// defaults to the mesh id.
    ///
    /// This only schedules a local supervisor per rank that posts a one-way
    /// spawn request; it does not wait for any actor to start. The returned
    /// mesh is usable immediately, because each proc queues messages for its
    /// actor until the actor starts; use [`ActorMesh::wait_started`] to
    /// wait. If a request cannot be initiated, every supervisor created so far
    /// receives a best-effort stop.
    pub fn spawn<A: RemoteSpawn>(
        &self,
        cx: &impl context::Actor,
        actor_mesh_id: ActorMeshId,
        params: &A::Params,
        supervision_display_name: Option<String>,
    ) -> crate::Result<ActorMesh<A>>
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

        ActorMesh::try_new(actor_mesh_id, region, members, stop_handles, display_name)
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

/// A reference to a stable snapshot of an [`ActorMesh`]: the cast and address
/// surface, cheap to clone and to serialize, built directly from actor refs.
///
/// Membership is a [`Region`] paired with exactly one actor ref per rank. The
/// mesh is identified by the [`ActorMeshId`] it was constructed with, which
/// slices and serialized copies keep. It has no remote supervision stream; a
/// caller monitors it on demand via [`ActorMeshRef::monitor`]. Multi-member
/// casting uses a bounded-fanout cast domain.
#[derive(typeuri::Named)]
pub struct ActorMeshRef<A: Referable> {
    id: ActorMeshId,
    members: Arc<DataActorMembers<A>>,
    cast_domain: Arc<ActorMeshCastDomain>,
    display_name: Option<Arc<DataMeshDisplayName>>,
    /// One monitor per caller, shared by the original ref, its copies, and its
    /// slices. Use `shared_monitor` to observe this ref's region.
    monitor: Arc<SharedMeshMonitor>,
}

struct DataActorMembers<A: Referable> {
    actors: ValueMesh<ActorRef<A>>,
    monitor_view: ActorLocal<Arc<MeshMonitor>>,
}

impl<A: Referable> DataActorMembers<A> {
    fn new(actors: ValueMesh<ActorRef<A>>) -> Self {
        Self {
            actors,
            monitor_view: ActorLocal::new(),
        }
    }
}

impl<A: Referable> ActorMeshRef<A> {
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
        Self {
            id,
            monitor: Arc::new(SharedMeshMonitor::new(members.region().clone())),
            members: Arc::new(DataActorMembers::new(members)),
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

    /// Create an actor mesh ref named `id` from a region and its actor refs.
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
        &self.members.actors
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
        // proc before supporting co-located ActorMeshRef members (D119701912).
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
        self.monitor
            .view(cx, self.members(), &self.members.monitor_view)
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

impl<A: Referable> Clone for ActorMeshRef<A> {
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

impl<A: Referable> fmt::Display for ActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl<A: Referable> fmt::Debug for ActorMeshRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorMeshRef")
            .field("id", &self.id)
            .field("members", self.members())
            .field("cast_domain", &self.cast_domain)
            .finish_non_exhaustive()
    }
}

impl<A: Referable> PartialEq for ActorMeshRef<A> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && (Arc::ptr_eq(&self.members, &other.members) || self.members() == other.members())
    }
}
impl<A: Referable> Eq for ActorMeshRef<A> {}

impl<A: Referable> Hash for ActorMeshRef<A> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.members().hash(state);
    }
}

impl<A: Referable> Serialize for ActorMeshRef<A> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // Actor-local monitors are process state, so serialization omits them.
        // Deserialization creates a fresh slot even when the new ref is used by
        // the same actor as the original ref.
        (
            &self.id,
            self.members(),
            &self.cast_domain.id,
            self.cast_domain.tiling_policy,
            &self.display_name,
        )
            .serialize(serializer)
    }
}

impl<'de, A: Referable> Deserialize<'de> for ActorMeshRef<A> {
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

impl<A: Referable> view::Ranked for ActorMeshRef<A> {
    type Item = ActorRef<A>;

    fn region(&self) -> &Region {
        self.members().region()
    }

    fn get(&self, rank: usize) -> Option<&Self::Item> {
        self.members().get(rank)
    }
}

impl<A: Referable> view::RankedSliceable for ActorMeshRef<A> {
    fn sliced(&self, region: Region) -> Self {
        let members = self.members().sliced(region);
        Self {
            id: self.id.clone(),
            cast_domain: Arc::new(ActorMeshCastDomain::derived(
                Self::cast_destinations(&members),
                self.cast_domain.tiling_policy,
            )),
            members: Arc::new(DataActorMembers::new(members)),
            display_name: self.display_name.clone(),
            monitor: Arc::clone(&self.monitor),
        }
    }
}

fn default_cast_tiling_policy() -> TilingPolicy {
    TilingPolicy::BoundedFanout {
        fanout: hyperactor_config::global::get(MAX_CAST_FANOUT).into(),
    }
}

struct ActorMeshCastDomain {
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

    fn ensure_materialized(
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

    fn cast<M: RemoteMessage>(
        &self,
        cx: &impl context::Actor,
        headers: Flattrs,
        message: M,
        return_undeliverable: bool,
    ) -> anyhow::Result<()> {
        if self.destinations.region().num_ranks() == 1 {
            let destination = self
                .destinations
                .get(0)
                .expect("a singleton cast domain has a destination");
            return destination.cast(cx, headers, message, return_undeliverable);
        }
        self.ensure_materialized(cx, &headers)?
            .cast_with_return_undeliverable(cx, headers, message, return_undeliverable)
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
    use super::ActorMeshRef;
    use crate::ProcMesh;
    use crate::ValueMesh;
    use crate::actor_mesh::ACTOR_MESH_ID;
    use crate::casting::CAST_POINT;
    use crate::host_mesh::PROC_SPAWN_MAX_IDLE;
    use crate::mesh_id::ActorMeshId;
    use crate::proc_mesh::ACTOR_SPAWN_MAX_IDLE;
    use crate::resource;
    use crate::supervision::MeshFailure;
    use crate::supervision::ProcFailure;
    use crate::supervision::typed_proc_failure;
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
        let mesh = ActorMeshRef::try_new(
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
            .expect("timed out waiting for data actor supervision");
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
        let spawners = ActorMeshRef::<SpawnActor>::try_new(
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
        let mut actors: ActorMesh<testactor::TestActor> = spawners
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
        let spawners = ActorMeshRef::<SpawnActor>::try_new(
            ActorMeshId::singleton(Label::strip("spawners")),
            extent!(procs = 1).into(),
            vec![actor_spawner.bind::<SpawnActor>()],
        )
        .expect("spawner mesh should be valid");
        let (entered, mut entering) = client.open_port();
        let mut actors: ActorMesh<testactor::GatedInitActor> = spawners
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
    fn test_actor_mesh_ref_is_detached_data_structure() {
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
            ActorMeshRef::try_new(id.clone(), region.clone(), members.clone()).unwrap();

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
        let data = &mesh;
        assert_eq!(data.members().values().count(), 2);
        let cast_domain_id = data.cast_domain.id.clone();
        assert!(matches!(
            data.cast_domain.tiling_policy,
            TilingPolicy::BoundedFanout { .. }
        ));

        let cloned = mesh.clone();
        let cloned_data = &cloned;
        assert_eq!(cloned_data.cast_domain.id, cast_domain_id);
        assert!(Arc::ptr_eq(&data.monitor, &cloned_data.monitor));

        let slice_region = region
            .range("replicas", 1..2)
            .expect("rank 1 slice should exist");
        let slice = mesh.sliced(slice_region.clone());
        let slice_data = &slice;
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
        let decoded_data = &decoded;
        assert_eq!(decoded_data.cast_domain.id, cast_domain_id);
        assert!(!Arc::ptr_eq(&data.monitor, &decoded_data.monitor));

        assert!(matches!(
            ActorMeshRef::try_new(id.clone(), region.clone(), vec![members[0].clone()]),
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
        let data = ActorMeshRef::with_cast_domain_config(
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
        let mesh = ActorMeshRef::try_new(
            ActorMeshId::instance(Label::new("data").unwrap()),
            region.clone(),
            vec![target.bind::<testactor::TestActor>()],
        )
        .expect("data ref should be valid");
        let baseline = proc.all_instance_keys().len();

        for _ in 0..20 {
            let slice = mesh.sliced(region.clone());
            let data = &slice;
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
        let mesh = ActorMeshRef::try_new(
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
        let left_clone = left.clone();
        let right = mesh.sliced(region.range("replicas", 1..3).unwrap());
        let left_monitor = left.shared_monitor(&sender.instance);
        assert!(Arc::ptr_eq(
            &left_monitor,
            &left_clone.shared_monitor(&sender.instance)
        ));
        let right_monitor = right.shared_monitor(&sender.instance);
        let mesh_monitor = mesh.shared_monitor(&sender.instance);
        assert!(Arc::ptr_eq(
            &mesh_monitor,
            &mesh.clone().shared_monitor(&sender.instance)
        ));
        let left_active = left_monitor.activate(&sender.instance);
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

        let cached_view = Arc::downgrade(&left_monitor);
        drop(left_active);
        drop(left_monitor);
        drop(left);
        assert!(cached_view.upgrade().is_some());
        drop(left_clone);
        assert!(cached_view.upgrade().is_none());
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
        let mesh = ActorMeshRef::try_new(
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

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn test_actor_mesh_slice_casts_only_to_slice_members() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(2).await;
        let pm: ProcMesh = hm
            .spawn(instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let actor_mesh: ActorMesh<testactor::TestActor> = pm.spawn(instance, "test", &()).unwrap();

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
            testactor::assert_casting_correctness(&host1.clone(), instance, None).await;

            {
                let host1_gpu1_region = host1
                    .region()
                    .range("gpus", 1..2)
                    .expect("nested slice should exist");
                let host1_gpu1 = host1.sliced(host1_gpu1_region);
                testactor::assert_casting_correctness(&host1_gpu1.clone(), instance, None).await;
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
        let actor_mesh: ActorMesh<testactor::TestActor> = pm.spawn(instance, "test", &()).unwrap();

        let host1_region = actor_mesh
            .region()
            .range("hosts", 1..2)
            .expect("host slice should exist");
        let host1 = actor_mesh.sliced(host1_region);
        assert_slice_cast_points(&host1.clone(), instance).await;

        let host1_gpu1_region = host1
            .region()
            .range("gpus", 1..2)
            .expect("nested slice should exist");
        let host1_gpu1 = host1.sliced(host1_gpu1_region);
        assert_slice_cast_points(&host1_gpu1.clone(), instance).await;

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
            if let Some(ActorErrorKind::Generic(msg)) = cause.actor_status.error() {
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
            proc_mesh.spawn(instance, "test", &()).unwrap();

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
            proc_mesh.spawn(instance, "test", &()).unwrap();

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
        let mesh = ActorMeshRef::try_new(
            ActorMeshId::singleton(Label::strip("data")),
            region.clone(),
            vec![actor.clone()],
        )
        .unwrap();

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

        assert!(matches!(
            mesh.cast_domain.cast_domain.entry(&client),
            hyperactor::actor_local::Entry::Vacant(_)
        ));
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
            .unwrap();

        let mut pong_mesh: ActorMesh<PingPongActor> = pong_proc_mesh
            .spawn(instance, "pong", &(None, None, None))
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
        pong_mesh.stop("test stop".to_string());
        pong_mesh.wait_for_terminal(instance).await;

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
            proc_mesh.spawn(instance, "test_actors", &()).unwrap();

        let mesh_ref = actor_mesh.deref().clone();

        let expected_actors = actor_mesh.values().count();
        assert!(expected_actors > 0, "Should have spawned some actors");

        // Time the stop operation
        let stop_start = tokio::time::Instant::now();
        actor_mesh.stop("test stop".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        let stop_duration = tokio::time::Instant::now().duration_since(stop_start);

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
        let next_event = actor_mesh.next_supervision_event(instance).await;
        let mesh_id = mesh_ref.id();
        assert_eq!(next_event.actor_mesh_name, Some(mesh_id.to_string()));
        assert!(matches!(
            next_event.event.actor_status,
            ActorStatus::Stopped(_)
        ));
        // Check that a cloned Ref from earlier gets the same event. Every clone
        // should get the same event, even if it's not a subscriber.
        let next_event = mesh_ref.next_supervision_event(instance).await;
        assert_eq!(next_event.actor_mesh_name, Some(mesh_id.to_string()));
        assert!(matches!(
            next_event.event.actor_status,
            ActorStatus::Stopped(_)
        ));

        let _ = hm.shutdown(instance).await;
    }
}
