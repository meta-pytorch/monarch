/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::any::type_name;
use std::fmt;
use std::hash::Hash;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use futures::future;
use hyperactor::ActorAddr;
use hyperactor::ActorRef;
use hyperactor::Endpoint as _;
use hyperactor::ProcAddr;
use hyperactor::RemoteMessage;
use hyperactor::RemoteSpawn;
use hyperactor::Uid;
use hyperactor::accum::IdleFlushReducerOpts;
use hyperactor::actor::remote::Remote;
use hyperactor::context;
use hyperactor::id::Label;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::NonZeroUsize;
use hyperactor_config::attrs::declare_attrs;
use hyperactor_remote::KeepaliveLink;
use hyperactor_remote::OrphanPolicy;
use hyperactor_remote::SupervisionOptions;
use hyperactor_remote::actor_spawner::SpawnActor;
use hyperactor_remote::proc_spawner::actor_spawner_uid;
use hyperactor_telemetry::hash_to_u64;
use ndslice::Extent;
use ndslice::ViewExt as _;
use ndslice::view;
use ndslice::view::CollectMeshExt;
use ndslice::view::Ranked;
use ndslice::view::Region;
use serde::Deserialize;
use serde::Serialize;
use typeuri::Named;

use crate::ActorMesh;
use crate::ActorMeshRef;
use crate::Error;
use crate::HostMeshRef;
use crate::ValueMesh;
use crate::actor_mesh::notify_mesh_created;
use crate::casting::CAST_POINT;
use crate::host_mesh::GET_PROC_STATE_MAX_IDLE;
use crate::host_mesh::host_agent::GetHostProcStates;
use crate::host_mesh::host_agent::ProcState;
use crate::mesh_id::ActorMeshId;
use crate::mesh_id::ProcMeshId;
use crate::mesh_id::ResourceId;
use crate::proc_agent::MESH_ORPHAN_TIMEOUT;
use crate::proc_agent::ProcAgent;
use crate::resource;
use crate::service_registry::EnsureService;
use crate::service_registry::EnsureServiceReply;
use crate::service_registry::ServiceRegistry;
use crate::service_registry::service_registry_ref;

declare_attrs! {
    /// Maximum gap between worker keepalives before its actor mesh owner is
    /// notified. Workers send keepalives every 5s, so the owner does not
    /// report a worker whose process freezes for this timeout less 5s.
    /// Keep this greater than `ACTOR_MONITOR_REQUEST_TIMEOUT` plus the monitor's
    /// initial delay (2s) and keepalive interval (5s), with delivery margin, so
    /// observers can report unresponsiveness before the owner permanently
    /// fails the worker. These timers have independent start times; scheduling
    /// delays can change the order in which their failures are observed.
    /// Remote orphan cleanup still uses `MESH_ORPHAN_TIMEOUT`, which should be at
    /// least this long, so that a worker tolerates a frozen owner as long as
    /// the owner tolerates a frozen worker.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_DATA_SUPERVISION_TIMEOUT".to_string()),
        Some("data_supervision_timeout".to_string()),
    ))
    pub attr DATA_SUPERVISION_TIMEOUT: Duration = Duration::from_secs(30);

    /// The maximum idle time between updates while spawning actor
    /// meshes.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_ACTOR_SPAWN_MAX_IDLE".to_string()),
        Some("actor_spawn_max_idle".to_string()),
    ))
    pub attr ACTOR_SPAWN_MAX_IDLE: Duration = Duration::from_secs(30);
}

/// The name of the mesh formed by a proc mesh's actor spawners.
const ACTOR_SPAWNER_MESH_NAME: &str = "actor_spawners";

/// Returns the telemetry `meshes.id` value for the synthetic client mesh
/// in a proc mesh. The client mesh has a singleton id, so the proc mesh id
/// distinguishes it from the client meshes of other proc meshes.
pub fn telemetry_client_mesh_id(proc_mesh_id: &ProcMeshId, actor_mesh_id: &ActorMeshId) -> u64 {
    hash_to_u64(&(proc_mesh_id, actor_mesh_id))
}

/// Returns the telemetry `meshes.id` value for an actor mesh whose
/// members share `uid`.
pub fn telemetry_actor_mesh_id(uid: &Uid) -> u64 {
    hash_to_u64(uid)
}

/// A reference to a single [`hyperactor::Proc`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProcRef {
    proc_id: ProcAddr,
    /// The rank of this proc at creation.
    create_rank: usize,
    /// The agent managing this proc.
    agent: ActorRef<ProcAgent>,
}

impl ProcRef {
    /// Create a new proc ref from the provided id, create rank and agent.
    pub fn new(proc_id: ProcAddr, create_rank: usize, agent: ActorRef<ProcAgent>) -> Self {
        Self {
            proc_id,
            create_rank,
            agent,
        }
    }

    pub fn proc_addr(&self) -> &ProcAddr {
        &self.proc_id
    }

    pub(crate) fn actor_addr(&self, id: &ActorMeshId) -> ActorAddr {
        self.proc_id.actor_addr_uid(id.uid().clone())
    }

    /// Return the actor spawner hosted by this proc.
    pub(crate) fn spawner(&self) -> ActorRef<SpawnActor> {
        ActorRef::attest(self.proc_id.actor_addr_uid(actor_spawner_uid()))
    }

    /// Return the registry that creates and owns this proc's singleton
    /// services.
    pub(crate) fn service_registry(&self) -> ActorRef<ServiceRegistry> {
        service_registry_ref(&self.proc_id)
    }
}

/// A mesh of processes.
#[derive(Debug)]
pub struct ProcMesh {
    #[allow(dead_code)]
    id: ProcMeshId,
    current_ref: ProcMeshRef,
    controller: Option<ActorRef<crate::mesh_controller::ProcMeshController>>,
}

impl ProcMesh {
    pub(crate) fn create(
        id: ProcMeshId,
        extent: Extent,
        hosts: HostMeshRef,
        ranks: Vec<ProcRef>,
    ) -> crate::Result<Self> {
        let region = extent.into();
        let ranks = Arc::new(ranks);

        // Set the global supervision sink to the first ProcAgent's
        // supervision event handler. Last-mesh-wins semantics: if a
        // previous mesh installed a sink, it is replaced.
        if let Some(first) = ranks.first() {
            crate::global_context::set_global_supervision_sink(
                first.agent.port::<ActorSupervisionEvent>(),
            );
        }

        let current_ref = ProcMeshRef::new(id.clone(), region, ranks, Some(hosts)).unwrap();

        // Notify telemetry that the ProcAgent mesh was created.
        {
            let name_str = id.to_string();
            let mesh_id_hash = hash_to_u64(&id);

            let hm = current_ref
                .host_mesh
                .as_ref()
                .expect("ProcMesh always has a host mesh");
            let parent_mesh_id = hash_to_u64(hm.id());
            let parent_view_json = serde_json::to_string(hm.region())
                .unwrap_or_else(|e| format!("encountered error when serializing region: {}", e));

            notify_mesh_created(
                hyperactor_telemetry::MeshEvent {
                    id: mesh_id_hash,
                    timestamp: std::time::SystemTime::now(),
                    class: "Proc".to_string(),
                    given_name: id
                        .display_label()
                        .map(|l| l.as_str())
                        .unwrap_or("unnamed")
                        .to_string(),
                    full_name: name_str,
                    shape_json: serde_json::to_string(&current_ref.region.extent())
                        .unwrap_or_default(),
                    parent_mesh_id: Some(parent_mesh_id),
                    parent_view_json: Some(parent_view_json),
                },
                current_ref
                    .ranks
                    .iter()
                    .map(|rank| (rank.create_rank, rank.agent.actor_addr().clone(), None)),
            );
        }

        Ok(Self {
            id,
            current_ref,
            controller: None,
        })
    }

    /// Set or clear the controller actor managing this mesh.
    pub(crate) fn set_controller(
        &mut self,
        controller: Option<ActorRef<crate::mesh_controller::ProcMeshController>>,
    ) {
        self.controller = controller;
    }

    /// Stop this mesh gracefully.
    ///
    /// If a `ProcMeshController` is present (owned meshes spawned from a host
    /// mesh), the stop is delegated to the controller via `resource::Stop`;
    /// the controller's handler posts `Stop` with
    /// `HostMeshRef::send_stop_proc_mesh`, then awaits
    /// `HostMeshRef::wait_proc_mesh_stopped`, which sends
    /// `WaitRankStatus{min_status: Stopped}` to the HostAgents and waits up
    /// to `PROC_STOP_MAX_IDLE` for every proc to reach `Stopped`. We then
    /// serialize behind that handler with a
    /// `GetState` to read the final statuses out of the controller's
    /// `health_state`. Without a controller, this calls the same two
    /// functions directly. Either way, it returns once every proc has
    /// stopped, failed, or timed out.
    pub async fn stop(&mut self, cx: &impl context::Actor, reason: String) -> anyhow::Result<()> {
        if let Some(controller) = self.controller.take() {
            let id = self.id.resource_id().clone();
            controller.post(
                cx,
                resource::Stop {
                    id: id.clone(),
                    reason,
                },
            );

            // The controller processes messages serially, so by the time it
            // gets to this `GetState`, its `health_state.statuses` already
            // reflects the outcome of `wait_proc_mesh_stopped` (Stopping, Stopped,
            // Failed, or Timeout on `PROC_STOP_MAX_IDLE` exhaustion).
            let (port, mut rx) = cx.mailbox().open_port();
            controller.post(
                cx,
                resource::GetState::<resource::mesh::State<()>> {
                    id: id.clone(),
                    reply: port.bind(),
                },
            );

            let statuses = rx.recv().await?;
            let Some(state) = &statuses.state else {
                anyhow::bail!(
                    "non-existent state in GetState reply from controller: {}",
                    controller.actor_addr()
                );
            };
            // `is_terminating` accepts Stopping, Stopped, Failed, and
            // Timeout. The controller's Stop handler has already awaited
            // (or timed out) the underlying HostAgent wait, so any rank
            // still in Running here means the controller never processed
            // the stop for that rank.
            let all_stopped = state.statuses.values().all(|s| s.is_terminating());
            if !all_stopped {
                anyhow::bail!(
                    "proc mesh {} not all procs reached terminating state after stop: {:?}",
                    id,
                    state.statuses,
                );
            }
            return Ok(());
        }

        let region = self.region.clone();
        let procs = self.current_ref.proc_ids().collect::<Vec<ProcAddr>>();
        // We use the proc mesh region rather than the host mesh region
        // because the host agent stores one entry per proc, not per host.
        let host_mesh = self
            .current_ref
            .host_mesh
            .as_ref()
            .expect("ProcMesh always has a host mesh");
        host_mesh.send_stop_proc_mesh(cx, procs.iter().cloned(), &region, reason);
        host_mesh
            .wait_proc_mesh_stopped(cx, &self.id, procs, region)
            .await
            .map(|_| ())
            .map_err(anyhow::Error::from)
    }
}

impl fmt::Display for ProcMesh {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.current_ref)
    }
}

impl Deref for ProcMesh {
    type Target = ProcMeshRef;

    fn deref(&self) -> &Self::Target {
        &self.current_ref
    }
}

impl Drop for ProcMesh {
    fn drop(&mut self) {
        tracing::info!(
            name = "ProcMeshStatus",
            proc_mesh = %self.id,
            status = "Dropped",
        );
    }
}

/// A reference to a ProcMesh, consisting of a set of ranked [`ProcRef`]s,
/// arranged into a region. ProcMeshes are named, uniquely identifying the
/// ProcMesh from which the reference was derived.
///
/// ProcMeshes can be sliced to create new ProcMeshes with a subset of the
/// original ranks.
#[derive(Debug, Clone, Named, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ProcMeshRef {
    id: ProcMeshId,
    region: Region,
    ranks: Arc<Vec<ProcRef>>,
    // Some if this was spawned from a host mesh, else none.
    host_mesh: Option<HostMeshRef>,
}
wirevalue::register_type!(ProcMeshRef);

impl ProcMeshRef {
    /// Create a new ProcMeshRef from the given id, region, ranks, and so on.
    #[allow(clippy::result_large_err)]
    fn new(
        id: ProcMeshId,
        region: Region,
        ranks: Arc<Vec<ProcRef>>,
        host_mesh: Option<HostMeshRef>,
    ) -> crate::Result<Self> {
        if ranks.is_empty() {
            return Err(crate::Error::ConfigurationError(anyhow::anyhow!(
                "empty proc meshes are not supported"
            )));
        }
        if region.num_ranks() != ranks.len() {
            return Err(crate::Error::InvalidRankCardinality {
                expected: region.num_ranks(),
                actual: ranks.len(),
            });
        }
        Ok(Self {
            id,
            region,
            ranks,
            host_mesh,
        })
    }

    /// Create a singleton ProcMeshRef, given the provided ProcRef and id.
    /// This is used to support creating local singleton proc meshes to support `this_proc()`
    /// in python client actors.
    pub fn new_singleton(id: ProcMeshId, proc_ref: ProcRef) -> crate::Result<Self> {
        let region: Region = Extent::unity().into();
        let ranks = Arc::new(vec![proc_ref]);
        Ok(Self {
            id,
            region,
            ranks,
            host_mesh: None,
        })
    }

    pub fn id(&self) -> &ProcMeshId {
        &self.id
    }

    pub fn host_mesh_id(&self) -> Option<&crate::mesh_id::HostMeshId> {
        self.host_mesh.as_ref().map(|h| h.id())
    }

    /// Returns the HostMeshRef that owns this ProcMeshRef, if any.
    pub fn hosts(&self) -> Option<&HostMeshRef> {
        self.host_mesh.as_ref()
    }

    /// Get the state of every proc in this proc mesh.
    ///
    /// Casts a single `GetHostProcStates` to the routing host-agent mesh
    /// carrying this mesh's selected global ranks (the mesh may be sliced, so
    /// they need not be a dense `0..n`). The cast may reach hosts that own no
    /// selected procs, but each HostAgent filters locally and only hosts with
    /// matching ranks reply. Replies reduce up the cast tree (fanning in at cast
    /// actor 0) instead of every host dialing this caller. When `keepalive` is
    /// `Some`, each proc's expiry is extended (orphan protection, as with
    /// `KeepaliveGetState`). Returns `None` when this proc mesh is not backed by
    /// a host mesh (local/in-process meshes). On timeout, ranks whose host did
    /// not reply are padded with a `Timeout` state.
    #[allow(clippy::result_large_err)]
    pub async fn states(
        &self,
        cx: &impl context::Actor,
        keepalive: Option<std::time::SystemTime>,
    ) -> crate::Result<Option<ValueMesh<resource::State<ProcState>>>> {
        // Only meaningful when this proc mesh is backed by a host mesh.
        let Some(host_mesh) = self.host_mesh.as_ref() else {
            return Ok(None);
        };
        let region = self.region.clone();
        let timeout = hyperactor_config::global::get(GET_PROC_STATE_MAX_IDLE);

        // Per-rank template seeded with `Timeout` placeholders. Hosts overlay
        // the ranks they own, so any rank never reported keeps its placeholder
        // and the result is a complete mesh with no post-hoc padding.
        let template: ValueMesh<resource::State<ProcState>> = self
            .ranks
            .iter()
            .map(|proc_ref| resource::State {
                id: ResourceId::new(
                    proc_ref.proc_id.uid().clone(),
                    proc_ref.proc_id.label().cloned(),
                ),
                status: resource::Status::Timeout(timeout),
                state: None,
                generation: 0,
                timestamp: std::time::SystemTime::now(),
            })
            .collect_mesh::<ValueMesh<_>>(region.clone())?;
        // Snapshot returned if no host replies before the idle timeout.
        let fallback = template.clone();

        // Accumulator port: receives sparse per-host overlays and emits the
        // merged full mesh (right-wins). The host mesh is a routing
        // over-approximation for sliced proc meshes; HostAgents that own
        // selected ranks post an overlay, others stay silent.
        let (port, rx) = cx.mailbox().open_idle_flush_accum_port(
            template,
            IdleFlushReducerOpts {
                idle_timeout: Duration::from_millis(50),
                abandon_timeout: Duration::from_secs(30),
                expected_updates_per_destination: NonZeroUsize::MIN,
            },
        );

        let reply = port.bind();

        host_mesh.agent_mesh().cast(
            cx,
            GetHostProcStates {
                proc_mesh_id: self.id.clone(),
                region: region.clone(),
                keepalive,
                reply,
            },
        )?;

        // Wait until every rank has reported (moved off its `Timeout`
        // placeholder) or we idle out. Either way the mesh is complete: ranks
        // whose host never replied stay `Timeout`, and a failed proc surfaces as
        // its `Failed` state rather than an error.
        let mesh =
            match resource::wait_mesh(rx, timeout, fallback, |s: &resource::State<ProcState>| {
                !matches!(s.status, resource::Status::Timeout(_))
            })
            .await
            {
                Ok(mesh) | Err(mesh) => mesh,
            };

        Ok(Some(mesh))
    }

    /// Returns an iterator over the proc ids in this mesh.
    pub(crate) fn proc_ids(&self) -> impl Iterator<Item = ProcAddr> {
        self.ranks.iter().map(|proc_ref| proc_ref.proc_id.clone())
    }

    /// Spawn an actor on all of the procs in this mesh, returning a new
    /// [`ActorMesh`] named by a fresh instance id derived from `name`.
    ///
    /// The spawn does not wait for the actors to start; see
    /// [`ProcMeshRef::spawn_with_name`].
    ///
    /// Bounds:
    /// - `A: Actor` - the actor actually runs inside each proc.
    /// - `A: Referable` - so we can return typed `ActorRef<A>`s
    ///   inside the mesh.
    /// - `A::Params: RemoteMessage` - spawn parameters must be
    ///   serializable and routable.
    pub fn spawn<A: RemoteSpawn, C: context::Actor>(
        &self,
        cx: &C,
        name: &str,
        params: &A::Params,
    ) -> crate::Result<ActorMesh<A>>
    where
        A::Params: RemoteMessage,
    {
        let id = ActorMeshId::instance(Label::strip(name));
        self.spawn_with_name(cx, id, params, None)
    }

    /// Ensure a 'service' actor on every proc in this mesh. Service actors
    /// are *singletons* per proc, using reserved names. The provided name
    /// is used verbatim as the actor's singleton uid, and thus it may be
    /// persistently looked up by constructing the appropriate name.
    ///
    /// The first call for a (proc, name) creates the actor; later calls with
    /// the same actor type and parameters return the existing actor. Each
    /// rank's outcome is reported as [`Error::ServiceError`], carrying a
    /// typed [`ServiceError`](crate::service_registry::ServiceError), or as
    /// [`Error::ServiceTimeout`] if the proc sends no update for
    /// [`ACTOR_SPAWN_MAX_IDLE`]. The registry sends updates while a service
    /// is in `init()`, so a slow `init()` does not time out. A failed rank
    /// does not roll back the other ranks.
    ///
    /// Services are owned by their proc, not by the caller: each proc's
    /// [`ServiceRegistry`] creates
    /// its services as local children and replies once they have finished
    /// `init()`. The returned [`ActorMeshRef`] is a non-owning cast/address
    /// surface: it cannot stop the services, stopping the caller does not
    /// stop them, and they stop with their proc. A service that stops or
    /// fails is terminal and is not recreated.
    ///
    /// To use a singleton uid while keeping the actors owned by the caller,
    /// use [`spawn_with_name`](Self::spawn_with_name) with
    /// [`ActorMeshId::singleton`]. The caller owns the returned [`ActorMesh`]
    /// and can stop it.
    #[hyperactor::instrument(fields(
        host_mesh=self.host_mesh_id().map(|id| id.to_string()),
        proc_mesh=self.id.to_string(),
        actor_name=name.to_string(),
    ))]
    pub async fn spawn_service<A: RemoteSpawn, C: context::Actor>(
        &self,
        cx: &C,
        name: &str,
        params: &A::Params,
    ) -> crate::Result<ActorMeshRef<A>>
    where
        A::Params: RemoteMessage,
    {
        if self.ranks.is_empty() {
            return Err(Error::ConfigurationError(anyhow::anyhow!(
                "cannot spawn an empty actor mesh"
            )));
        }
        let label = Label::strip(name);
        let id = ActorMeshId::singleton(label.clone());
        let region = self.region().clone();
        let actor_type = Remote::collect()
            .name_of::<A>()
            .ok_or(Error::ActorTypeNotRegistered(type_name::<A>().to_string()))?
            .to_string();
        let serialized_params = bincode::serde::encode_to_vec(params, bincode::config::legacy())?;

        // Post one ensure per rank to that proc's service registry, then
        // gather the replies. Each registry creates its service once (SVC-1)
        // and replies after the service's `init()` (SVC-4).
        let replies = self
            .ranks
            .iter()
            .enumerate()
            .map(|(rank, proc_ref)| {
                let point = region
                    .extent()
                    .point_of_rank(rank)
                    .expect("proc mesh rank must have a point");
                let mut environment = cx.instance().actor_environment().clone();
                environment
                    .set(CAST_POINT, point)
                    .map_err(|error| Error::Other(error.into()))?;
                let (reply, reply_rx) = cx.mailbox().open_port::<EnsureServiceReply>();
                let mut port = proc_ref.service_registry().port();
                port.return_undeliverable(false);
                port.post(
                    cx,
                    EnsureService {
                        name: label.clone(),
                        actor_type: actor_type.clone(),
                        params: serialized_params.clone(),
                        environment,
                        reply: reply.bind(),
                    },
                );
                Ok(reply_rx)
            })
            .collect::<crate::Result<Vec<_>>>()?;

        // Each rank has its own idle timeout, reset by every update (SVC-4).
        let timeout = hyperactor_config::global::get(ACTOR_SPAWN_MAX_IDLE);
        let members =
            future::try_join_all(replies.into_iter().enumerate().map(|(rank, mut reply_rx)| {
                let label = label.clone();
                async move {
                    loop {
                        let reply = tokio::time::timeout(timeout, reply_rx.recv())
                            .await
                            .map_err(|_| Error::ServiceTimeout {
                                name: label.clone(),
                                rank,
                                timeout,
                            })?
                            .map_err(|error| Error::Other(error.into()))?;
                        match reply {
                            EnsureServiceReply::Initializing => continue,
                            EnsureServiceReply::Done(result) => {
                                return result
                                    .map(ActorRef::attest)
                                    .map_err(|error| Error::ServiceError { rank, error });
                            }
                        }
                    }
                }
            }))
            .await?;

        let mesh_ref = ActorMeshRef::try_new(id.clone(), region, members)?;
        self.notify_actor_mesh_created(telemetry_actor_mesh_id(id.uid()), &id, actor_type, None);
        Ok(mesh_ref)
    }

    /// Spawn an actor on all procs in this mesh under the given
    /// [`ActorMeshId`], returning a new [`ActorMesh`].
    /// `actor_mesh_id` identifies the mesh and its members, and must be used
    /// for a single spawn: share the resulting mesh reference rather than
    /// spawning the same id twice. `supervision_display_name` names the actors
    /// in telemetry.
    ///
    /// This posts a spawn request to each proc's actor spawner and returns
    /// without waiting for the actors to start; see
    /// [`ActorMeshRef::spawn`]. Messages sent to the mesh are queued behind
    /// the spawn request.
    ///
    /// Actor meshes deliver unhandled failures to the owner's
    /// [`Actor::handle_supervision_event`](hyperactor::Actor::handle_supervision_event).
    /// Observe a mesh without owning it with
    /// [`ActorMeshRef::next_supervision_event`].
    ///
    /// Bounds:
    /// - `A: Actor` - the actor actually runs inside each proc.
    /// - `A: Referable` - so we can return typed `ActorRef<A>`s inside the mesh.
    /// - `A::Params: RemoteMessage` - spawn parameters must be serializable and routable.
    #[hyperactor::instrument(fields(
        host_mesh=self.host_mesh_id().map(|id| id.to_string()),
        proc_mesh=self.id.to_string(),
        actor_name=actor_mesh_id.to_string(),
    ))]
    pub fn spawn_with_name<A: RemoteSpawn, C: context::Actor>(
        &self,
        cx: &C,
        actor_mesh_id: ActorMeshId,
        params: &A::Params,
        supervision_display_name: Option<String>,
    ) -> crate::Result<ActorMesh<A>>
    where
        A::Params: RemoteMessage,
    {
        let actor_name = actor_mesh_id.to_string();
        tracing::info!(
            name = "ActorMeshStatus",
            status = "Spawn::Attempt",
            actor_name = actor_name.as_str(),
        );
        let result =
            self.spawn_with_name_inner(cx, actor_mesh_id, params, supervision_display_name);
        match &result {
            Ok(_) => tracing::info!(
                name = "ActorMeshStatus",
                status = "Spawn::Success",
                actor_name = actor_name.as_str(),
            ),
            Err(error) => tracing::error!(
                name = "ActorMeshStatus",
                status = "Spawn::Failed",
                actor_name = actor_name.as_str(),
                %error,
            ),
        }
        result
    }

    fn spawn_with_name_inner<A: RemoteSpawn, C: context::Actor>(
        &self,
        cx: &C,
        actor_mesh_id: ActorMeshId,
        params: &A::Params,
        supervision_display_name: Option<String>,
    ) -> crate::Result<ActorMesh<A>>
    where
        A::Params: RemoteMessage,
    {
        let actor_type = Remote::collect()
            .name_of::<A>()
            .ok_or(Error::ActorTypeNotRegistered(type_name::<A>().to_string()))?
            .to_string();
        let mesh = self.spawners().spawn(
            cx,
            actor_mesh_id.clone(),
            params,
            supervision_display_name.clone(),
        )?;
        self.notify_actor_mesh_created(
            telemetry_actor_mesh_id(actor_mesh_id.uid()),
            &actor_mesh_id,
            actor_type,
            supervision_display_name.as_deref(),
        );
        Ok(mesh)
    }

    /// The actor spawners of this mesh's procs, in rank order.
    pub fn spawners(&self) -> ActorMeshRef<SpawnActor> {
        ActorMeshRef::try_new(
            ActorMeshId::singleton(Label::strip(ACTOR_SPAWNER_MESH_NAME)),
            self.region().clone(),
            self.ranks.iter().map(ProcRef::spawner).collect(),
        )
        .expect("proc mesh has one proc per rank")
    }

    /// Record an actor mesh and each of its actors in telemetry under
    /// `telemetry_mesh_id`.
    fn notify_actor_mesh_created(
        &self,
        telemetry_mesh_id: u64,
        actor_mesh_id: &ActorMeshId,
        actor_type: String,
        supervision_display_name: Option<&str>,
    ) {
        // The rank is the actor's position within the actor mesh (not the
        // proc's create_rank, which reflects the original unsliced mesh).
        let actors = self.ranks.iter().enumerate().map(|(rank, proc_ref)| {
            let display_name = supervision_display_name.map(|sdn| {
                let point = self.region().extent().point_of_rank(rank).unwrap();
                crate::actor_display_name(sdn, &point)
            });
            (rank, proc_ref.actor_addr(actor_mesh_id), display_name)
        });
        notify_mesh_created(
            hyperactor_telemetry::MeshEvent {
                id: telemetry_mesh_id,
                timestamp: std::time::SystemTime::now(),
                class: supervision_display_name
                    .and_then(python_class_from_supervision_name)
                    .unwrap_or(actor_type),
                given_name: actor_mesh_id
                    .display_label()
                    .map(|l| l.as_str())
                    .unwrap_or("unnamed")
                    .to_string(),
                full_name: actor_mesh_id.to_string(),
                shape_json: serde_json::to_string(&self.region().extent()).unwrap_or_default(),
                parent_mesh_id: Some(hash_to_u64(self.id())),
                parent_view_json: serde_json::to_string(self.region()).ok(),
            },
            actors,
        );
    }
}

impl fmt::Display for ProcMeshRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{{{}}}", self.id, self.region)
    }
}

impl view::Ranked for ProcMeshRef {
    type Item = ProcRef;

    fn region(&self) -> &Region {
        &self.region
    }

    fn get(&self, rank: usize) -> Option<&Self::Item> {
        self.ranks.get(rank)
    }
}

impl view::RankedSliceable for ProcMeshRef {
    /// Return a pure slice of this proc mesh.
    fn sliced(&self, region: Region) -> Self {
        debug_assert!(region.is_subset(view::Ranked::region(self)));
        let ranks = self
            .region()
            .remap(&region)
            .unwrap()
            .map(|index| self.get(index).unwrap().clone())
            .collect::<Vec<_>>();

        Self {
            id: self.id.clone(),
            region,
            ranks: Arc::new(ranks),
            host_mesh: self.host_mesh.clone(),
        }
    }
}

/// How often actor mesh workers send keepalives, independent of the timeouts
/// unless a timeout is shorter than twice this.
const ACTOR_MESH_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// The keepalive link and supervision options for actor mesh workers. The
/// owner detects failures after [`DATA_SUPERVISION_TIMEOUT`]; workers clean up
/// orphaned actors after [`MESH_ORPHAN_TIMEOUT`]. Without an orphan timeout,
/// the keepalive still detects failures for the owner, but a worker that loses
/// its owner leaves the actor running. Workers send keepalives every
/// [`ACTOR_MESH_KEEPALIVE_INTERVAL`], or every half of the shorter timeout if that
/// is shorter, so that each keepalive supersedes the supervisor's deadline
/// before it expires.
pub(crate) fn actor_mesh_supervision() -> (KeepaliveLink, SupervisionOptions) {
    let orphan_timeout = hyperactor_config::global::get(MESH_ORPHAN_TIMEOUT);
    let supervision_timeout = hyperactor_config::global::get(DATA_SUPERVISION_TIMEOUT);
    let options = SupervisionOptions {
        orphan_policy: match orphan_timeout {
            Some(_) => OrphanPolicy::Stop,
            None => OrphanPolicy::Detach,
        },
    };
    let orphan_timeout = orphan_timeout.unwrap_or(Duration::from_secs(60));
    let interval = ACTOR_MESH_KEEPALIVE_INTERVAL
        .min(orphan_timeout.min(supervision_timeout) / 2)
        .max(Duration::from_millis(1));
    let liveness =
        KeepaliveLink::new(interval, orphan_timeout).with_supervisor_timeout(supervision_timeout);
    (liveness, options)
}

/// Extract a Python class display name from a supervision display name.
///
/// The supervision display name format is `{instance}.<{module}.{ClassName} {mesh_name}>`.
/// Returns `"Python<ClassName>"` if the format matches, `None` otherwise.
///
/// Scope note: this function is used only by telemetry
/// (`MeshEvent.class`), which needs the Python class as a
/// structured string and has no structured carrier today. It is
/// not on the supervision rendering path.
///
/// TODO: retained only because the telemetry path needs a
/// structured Python-class string and this is the only available
/// source. A follow-up should add a structured carrier (e.g. an
/// `actor_class` field on `ActorSupervisionEvent`, or a dedicated
/// telemetry-side field) and delete this function.
fn python_class_from_supervision_name(sdn: &str) -> Option<String> {
    let inner = sdn.rsplit_once('<')?.1.strip_suffix('>')?;
    let qualified = inner.split_whitespace().next()?;
    let class_name = qualified.rsplit_once('.')?.1;
    Some(format!("Python<{class_name}>"))
}

#[cfg(test)]
mod tests {
    #[cfg(fbcode_build)]
    use std::collections::HashMap;
    #[cfg(fbcode_build)]
    use std::collections::HashSet;
    #[cfg(fbcode_build)]
    use std::ops::Deref;
    use std::time::Duration;

    #[cfg(fbcode_build)]
    use hyperactor::ActorEnvironment;
    #[cfg(fbcode_build)]
    use hyperactor::Endpoint as _;
    #[cfg(fbcode_build)]
    use hyperactor::Instance;
    #[cfg(fbcode_build)]
    use hyperactor::StatusMessage;
    #[cfg(fbcode_build)]
    use hyperactor::actor::ActorStatus;
    #[cfg(fbcode_build)]
    use hyperactor::context::Mailbox;
    #[cfg(fbcode_build)]
    use hyperactor::id::Label;
    use hyperactor::monitor::MonitorFailure;
    #[cfg(fbcode_build)]
    use hyperactor_config::Flattrs;
    use hyperactor_remote::KeepaliveLink;
    use hyperactor_remote::OrphanPolicy;
    use hyperactor_remote::SupervisionOptions;
    #[cfg(fbcode_build)]
    use hyperactor_telemetry::EntityEvent;
    #[cfg(fbcode_build)]
    use hyperactor_telemetry::TraceEvent;
    #[cfg(fbcode_build)]
    use hyperactor_telemetry::TraceEventSink;
    #[cfg(fbcode_build)]
    use hyperactor_telemetry::hash_to_u64;
    #[cfg(fbcode_build)]
    use ndslice::ViewExt as _;
    #[cfg(fbcode_build)]
    use ndslice::extent;
    #[cfg(fbcode_build)]
    use ndslice::view::Ranked as _;
    #[cfg(fbcode_build)]
    use timed_test::assert_no_process_leak;
    #[cfg(fbcode_build)]
    use timed_test::async_timed_test;
    #[cfg(fbcode_build)]
    use tokio::task::spawn_blocking;
    #[cfg(fbcode_build)]
    use uuid::Uuid;

    use super::DATA_SUPERVISION_TIMEOUT;
    use super::actor_mesh_supervision;
    #[cfg(fbcode_build)]
    use super::telemetry_actor_mesh_id;
    #[cfg(fbcode_build)]
    use crate::ActorMesh;
    #[cfg(fbcode_build)]
    use crate::ActorMeshRef;
    #[cfg(fbcode_build)]
    use crate::actor_mesh::notify_mesh_created;
    #[cfg(fbcode_build)]
    use crate::casting::CAST_POINT;
    #[cfg(fbcode_build)]
    use crate::host_mesh::PROC_SPAWN_MAX_IDLE;
    #[cfg(fbcode_build)]
    use crate::mesh_id::ActorMeshId;
    use crate::proc_agent::MESH_ORPHAN_TIMEOUT;
    #[cfg(fbcode_build)]
    use crate::resource::Status;
    #[cfg(fbcode_build)]
    use crate::service_registry::ServiceError;
    #[cfg(fbcode_build)]
    use crate::supervision::ProcFailure;
    #[cfg(fbcode_build)]
    use crate::supervision::typed_proc_failure;
    #[cfg(fbcode_build)]
    use crate::testactor;
    #[cfg(fbcode_build)]
    use crate::testing;

    #[test]
    fn actor_mesh_supervision_follows_orphan_timeout() {
        let config = hyperactor_config::global::lock();
        let _supervision = config.override_key(DATA_SUPERVISION_TIMEOUT, Duration::from_secs(4));
        {
            let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, Some(Duration::from_secs(10)));
            assert_eq!(
                actor_mesh_supervision(),
                (
                    KeepaliveLink::new(Duration::from_secs(2), Duration::from_secs(10))
                        .with_supervisor_timeout(Duration::from_secs(4)),
                    SupervisionOptions {
                        orphan_policy: OrphanPolicy::Stop,
                    },
                ),
                "an orphan timeout should stop actors whose owner is lost"
            );
        }

        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, None);
        let (_, options) = actor_mesh_supervision();
        assert_eq!(
            options.orphan_policy,
            OrphanPolicy::Detach,
            "disabling the orphan timeout should leave actors running when their owner is lost"
        );
    }

    #[test]
    fn actor_mesh_supervision_keeps_the_keepalive_interval() {
        let monitor_timeout = *hyperactor::config::ACTOR_MONITOR_REQUEST_TIMEOUT
            .default()
            .unwrap();
        assert!(
            monitor_timeout + Duration::from_secs(2) + super::ACTOR_MESH_KEEPALIVE_INTERVAL
                < *DATA_SUPERVISION_TIMEOUT.default().unwrap(),
            "the default monitor timeout must leave polling, keepalive, and delivery margin before owner failure"
        );
        assert_eq!(
            DATA_SUPERVISION_TIMEOUT.default(),
            Some(&Duration::from_secs(30))
        );
        assert_eq!(
            MESH_ORPHAN_TIMEOUT.default(),
            Some(&Some(Duration::from_secs(60))),
            "workers must tolerate a frozen owner as long as owners tolerate a frozen worker"
        );
        let config = hyperactor_config::global::lock();
        let _supervision = config.override_key(DATA_SUPERVISION_TIMEOUT, Duration::from_secs(30));
        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, Some(Duration::from_secs(60)));
        let (liveness, _) = actor_mesh_supervision();
        assert_eq!(
            liveness,
            KeepaliveLink::new(Duration::from_secs(5), Duration::from_secs(60))
                .with_supervisor_timeout(Duration::from_secs(30)),
            "longer timeouts must not send keepalives less often"
        );
    }

    #[cfg(fbcode_build)]
    async fn execute_spawn_actor() {
        hyperactor_telemetry::initialize_logging(hyperactor_telemetry::DefaultTelemetryClock {});

        let instance = testing::instance();

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let actor_mesh = proc_mesh.spawn(instance, "test", &()).unwrap();
        testactor::assert_mesh_shape(actor_mesh.actor_mesh_ref()).await;

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn spawn_uses_default_actor_spawner() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "spawn", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");

        let mut actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::instance(Label::strip("default_spawner")),
                &(),
                None,
            )
            .expect("spawn actor mesh through default spawner");
        assert_eq!(actor_mesh.region().num_ranks(), 2);
        let actor_uids: HashSet<_> = actor_mesh
            .values()
            .map(|actor| actor.actor_addr().id().uid().clone())
            .collect();
        assert_eq!(
            actor_uids.len(),
            1,
            "all actor mesh members should share one uid"
        );

        // Message every rank before any of them can have started.
        let (port, mut rx) = instance.mailbox().open_port();
        for actor in actor_mesh.values() {
            actor.post(instance, testactor::GetActorId(port.bind()));
        }
        let mut replied = HashSet::new();
        for _ in 0..actor_mesh.region().num_ranks() {
            let (actor_addr, _seq) = tokio::time::timeout(Duration::from_secs(60), rx.recv())
                .await
                .expect("timed out waiting for a rank to reply")
                .expect("reply port closed");
            replied.insert(actor_addr);
        }
        assert_eq!(
            replied,
            actor_mesh
                .values()
                .map(|actor| actor.actor_addr().clone())
                .collect::<HashSet<_>>(),
            "every rank should receive the message sent before it started"
        );

        let actor_mesh_ref = actor_mesh.deref().clone();
        let mut supervision = Box::pin(actor_mesh_ref.next_supervision_event(instance));
        tokio::select! {
            failure = &mut supervision => {
                panic!("actor mesh ref failed before owner stop: {failure:?}")
            }
            _ = tokio::task::yield_now() => {}
        }
        actor_mesh.stop("test complete".to_string());
        let failure = tokio::time::timeout(Duration::from_secs(10), supervision)
            .await
            .expect("timed out waiting for the actor mesh ref to observe owner stop");
        assert!(
            failure.event.actor_status.is_terminal(),
            "owner stop should remain visible as a terminal status to refs"
        );
        // A repeated stop does nothing.
        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        let outcomes = actor_mesh.monitor(instance).wait_all_terminal().await;
        assert!(
            outcomes.iter().all(|outcome| matches!(
                outcome,
                MonitorFailure::ActorStopped { .. } | MonitorFailure::ActorGone { .. }
            )),
            "every rank should be stopped once wait_for_terminal returns: {outcomes:?}"
        );

        hm.shutdown(instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn spawn_serializes_params_once() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "serialize_once", extent!(gpus = 4), None, None)
            .await
            .expect("spawn proc mesh");

        let before = testactor::SerializeCountingParams::times_serialized();
        let mut actor_mesh: ActorMesh<testactor::SerializeCountingActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::instance(Label::strip("serialize_once")),
                &testactor::SerializeCountingParams,
                None,
            )
            .expect("spawn actor mesh");
        assert_eq!(
            testactor::SerializeCountingParams::times_serialized() - before,
            1,
            "spawning on 4 ranks should serialize the params once, not once per rank"
        );

        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        hm.shutdown(instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    /// A mesh names an actor whose process died by the supervision display
    /// name and the actor's point in the mesh it was spawned over, also when
    /// observed through a slice.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn spawn_names_actors_lost_with_their_process() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "named_actors", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");
        let mut actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::instance(Label::strip("named_actors")),
                &(),
                Some("client.<testactor.TestActor named_actors>".to_string()),
            )
            .expect("spawn actor mesh");
        let rank1 = actor_mesh
            .range("gpus", 1..2)
            .expect("rank 1 slice should be valid");

        rank1
            .cast(
                instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::ProcessExit(1),
                    send_to_children: false,
                },
            )
            .expect("cast process exit");
        let failure = tokio::time::timeout(
            Duration::from_secs(60),
            rank1.next_supervision_event(instance),
        )
        .await
        .expect("timed out waiting for the lost actor's failure");
        assert_eq!(
            failure.event.display_name.as_deref(),
            Some("client.<testactor.TestActor named_actors{'hosts': 0/1, 'gpus': 1/2}>"),
            "the failure should name the actor by its point in the spawned mesh"
        );
        assert_eq!(
            typed_proc_failure(&failure.event.actor_status),
            (
                "the process this actor was running on exited with non-zero code 1",
                ProcFailure::Exited {
                    code: 1,
                    stderr_tail: vec![],
                },
            ),
            "the failure should report its process's exit status"
        );

        actor_mesh.stop("test complete".to_string());
        let _ = hm.shutdown(instance).await;
    }

    /// Once an actor's process exits, its host answers status queries for
    /// the actor with the exit code.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn host_answers_status_for_actor_whose_process_exited() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "exited", extent!(gpus = 1), None, None)
            .await
            .expect("spawn proc mesh");
        let actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::instance(Label::strip("exited")),
                &(),
                None,
            )
            .expect("spawn actor mesh");
        let actor = actor_mesh
            .values()
            .next()
            .expect("one actor")
            .actor_addr()
            .clone();

        actor_mesh
            .cast(
                instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::ProcessExit(70),
                    send_to_children: false,
                },
            )
            .expect("cast process exit");
        let status = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let (reply, rx) = instance.mailbox().open_once_port::<Option<ActorStatus>>();
                actor.status_port().post(
                    instance,
                    StatusMessage::GetStatus {
                        reply: reply.bind(),
                        delivery: None,
                    },
                );
                if let Ok(Ok(Some(status))) =
                    tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
                    && status.is_terminal()
                {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the host should answer for the actor of an exited process");
        assert_eq!(
            typed_proc_failure(&status),
            (
                "the process this actor was running on exited with non-zero code 70",
                ProcFailure::Exited {
                    code: 70,
                    stderr_tail: vec![],
                },
            )
        );

        let _ = hm.shutdown(instance).await;
    }

    #[cfg(fbcode_build)]
    struct EntityEventSink(std::sync::mpsc::Sender<EntityEvent>);

    #[cfg(fbcode_build)]
    impl TraceEventSink for EntityEventSink {
        fn consume(&mut self, event: &TraceEvent) -> anyhow::Result<()> {
            if let TraceEvent::Entity(event) = event {
                let _ = self.0.send(event.clone());
            }
            Ok(())
        }

        fn flush(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn empty_actor_mesh_casts_emit_no_telemetry() {
        hyperactor_telemetry::initialize_logging_for_test();
        let (sender, events) = std::sync::mpsc::channel();
        hyperactor_telemetry::register_sink(Box::new(EntityEventSink(sender)));

        let instance = testing::instance();
        let region: ndslice::Region = extent!(ranks = 0).into();
        let mesh_id = ActorMeshId::instance(Label::strip("empty_mesh"));
        let actor_mesh = ActorMeshRef::<testactor::TestActor>::try_new(
            mesh_id.clone(),
            region.clone(),
            Vec::new(),
        )
        .unwrap();
        let mesh_ids = [telemetry_actor_mesh_id(mesh_id.uid())];
        let (port, _replies) = instance.open_port();
        let message = testactor::GetActorId(port.bind());
        actor_mesh.cast(instance, message.clone()).unwrap();
        actor_mesh.cast_choose_with_headers(instance, Flattrs::new(), message.clone());

        // The marker shares the event queue with sent messages, so receiving it
        // confirms that all preceding cast telemetry has been consumed.
        let marker_id = hash_to_u64(&hyperactor::Uid::anonymous());
        notify_mesh_created(
            hyperactor_telemetry::MeshEvent {
                id: marker_id,
                timestamp: std::time::SystemTime::now(),
                class: "marker".to_string(),
                given_name: "marker".to_string(),
                full_name: "marker".to_string(),
                shape_json: "{}".to_string(),
                parent_mesh_id: None,
                parent_view_json: None,
            },
            std::iter::empty(),
        );
        spawn_blocking(move || {
            loop {
                match events.recv_timeout(Duration::from_secs(30)).unwrap() {
                    EntityEvent::Mesh(event) if event.id == marker_id => break,
                    EntityEvent::SentMessage(event) => assert!(
                        !mesh_ids.contains(&event.actor_mesh_id),
                        "empty cast emitted a sent message: {event:?}"
                    ),
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn spawn_emits_actor_mesh_telemetry() {
        hyperactor_telemetry::initialize_logging_for_test();
        let (sender, events) = std::sync::mpsc::channel();
        hyperactor_telemetry::register_sink(Box::new(EntityEventSink(sender)));

        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "telemetry", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");
        let mut actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::instance(Label::strip("telemetry_mesh")),
                &(),
                Some("telemetry_mesh<test.TelemetryActor>".to_string()),
            )
            .expect("spawn actor mesh");
        let (port, _replies) = instance.open_port();
        actor_mesh
            .cast(instance, testactor::GetActorId(port.bind()))
            .expect("cast to actor mesh");

        let mesh_id =
            telemetry_actor_mesh_id(actor_mesh.get(0).expect("rank 0").actor_addr().uid());
        let mut mesh = None;
        let mut actor_ranks = HashSet::new();
        let mut sent = false;
        while mesh.is_none() || actor_ranks.len() < 2 || !sent {
            match events
                .recv_timeout(Duration::from_secs(30))
                .expect("timed out waiting for actor mesh telemetry")
            {
                EntityEvent::Mesh(event) if event.id == mesh_id => mesh = Some(event),
                EntityEvent::Actor(event) if event.mesh_id == mesh_id => {
                    actor_ranks.insert(event.rank);
                }
                EntityEvent::SentMessage(event) if event.actor_mesh_id == mesh_id => sent = true,
                _ => {}
            }
        }
        let mesh = mesh.unwrap();
        assert_eq!(mesh.class, "Python<TelemetryActor>");
        assert_eq!(mesh.given_name, "telemetry_mesh");
        assert_eq!(mesh.parent_mesh_id, Some(hash_to_u64(proc_mesh.id())));

        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        hm.shutdown(instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn spawn_returns_actor_mesh_and_services_return_refs() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "configured_spawn", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");

        let mut actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn(instance, "configured_actor", &())
            .expect("initiate actor mesh spawn");
        assert_eq!(
            actor_mesh.region().num_ranks(),
            2,
            "spawn should cover all proc mesh ranks"
        );
        assert!(
            actor_mesh.values().all(|actor| {
                actor.actor_addr().label().map(|label| label.as_str()) == Some("configured_actor")
            }),
            "spawn should preserve the requested actor label"
        );

        let _service: ActorMeshRef<testactor::TestActor> = proc_mesh
            .spawn_service(instance, "configured_service", &())
            .await
            .expect("spawn service");

        let mut singleton: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                instance,
                ActorMeshId::singleton(Label::strip("owned_singleton")),
                &(),
                None,
            )
            .expect("spawn caller-owned singleton actors");
        assert!(
            singleton
                .values()
                .all(|actor| actor.actor_addr().uid().is_singleton())
        );
        testactor::assert_casting_correctness(&singleton.actor_mesh_ref(), instance, None).await;
        singleton.stop("test complete".to_string());
        singleton.wait_for_terminal(instance).await;

        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        hm.shutdown(instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_system_actor_init_failure_reports_via_supervision() {
        let instance = testing::instance();
        let mut owner = instance
            .proc()
            .actor_instance::<testing::TestRootClient>("failed_system_owner")
            .expect("create owner instance");
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(
                instance,
                "system_init_failure",
                extent!(gpus = 1),
                None,
                None,
            )
            .await
            .expect("spawn proc mesh");
        let mesh_id = ActorMeshId::instance(Label::strip("failed_system_actor"));
        let mesh: ActorMesh<testactor::FailingCreateTestActor> = proc_mesh
            .spawn_with_name(&owner.instance, mesh_id.clone(), &(), None)
            .expect("spawn returns before construction finishes");
        let error = mesh
            .wait_started(&owner.instance)
            .await
            .expect_err("failed system actor construction must end the startup wait");
        assert!(matches!(error, crate::Error::ActorSpawnError { .. }));
        let event = tokio::time::timeout(Duration::from_secs(30), owner.supervision.recv())
            .await
            .expect("system actor failure should reach its owner")
            .expect("owner supervision channel should stay open");
        assert!(event.is_error());
        assert_eq!(
            event.labels.get(crate::actor_mesh::ACTOR_MESH_ID),
            Some(mesh_id)
        );
        assert!(
            event.to_string().contains("test failure"),
            "system actor supervision should retain the construction error: {event}"
        );
        owner.instance.stop_children("test complete").await;
        owner.instance.close_client("test complete");
        hm.shutdown(instance).await.expect("shut down host mesh");
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_system_actor_stops_with_requester() {
        let instance = testing::instance();
        let owner = instance
            .proc()
            .actor_instance::<testing::TestRootClient>("stopping_system_owner")
            .expect("create owner instance");
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "system_owner_stop", extent!(gpus = 2), None, None)
            .await
            .expect("spawn proc mesh");
        let mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                &owner.instance,
                ActorMeshId::instance(Label::strip("owned_system_actor")),
                &(),
                None,
            )
            .expect("spawn system actor mesh");
        testactor::assert_casting_correctness(&mesh.actor_mesh_ref(), instance, None).await;
        let monitor = mesh.monitor(instance);
        owner.instance.stop_children("owner stopping").await;
        owner.instance.close_client("owner stopped");
        let outcomes = tokio::time::timeout(Duration::from_secs(30), monitor.wait_all_terminal())
            .await
            .expect("system actors should terminate with their requester");
        assert!(
            outcomes.iter().all(|outcome| matches!(
                outcome,
                MonitorFailure::ActorStopped { .. } | MonitorFailure::ActorGone { .. }
            )),
            "requester teardown should stop every system actor: {outcomes:?}"
        );
        let survivor: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn(instance, "surviving_proc", &())
            .expect("requester teardown should keep the target procs alive");
        testactor::assert_casting_correctness(&survivor.actor_mesh_ref(), instance, None).await;
        hm.shutdown(instance).await.expect("shut down host mesh");
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn actor_environment_survives_two_remote_hops_and_shapes_cast_point() {
        const SENTINEL: u64 = 0xA0FE;
        let operation_timeout = Duration::from_secs(120);

        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, operation_timeout);
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            operation_timeout,
        );

        let base = testing::instance();
        let persistent_point = extent!(persistent = 3).point_of_rank(2).unwrap();
        let mut environment = ActorEnvironment::default();
        environment
            .set(testactor::ACTOR_ENVIRONMENT_TEST_TAG, SENTINEL)
            .expect("seed persistent tag");
        environment
            .set(CAST_POINT, persistent_point.clone())
            .expect("seed persistent cast-point collision");
        let root = base
            .proc()
            .actor_instance_in_environment::<testing::TestRootClient>(
                &format!("actor_environment_root_{}", Uuid::now_v7()),
                environment,
            )
            .expect("create seeded root instance");

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(
                &root.instance,
                "actor_environment",
                extent!(gpus = 2),
                None,
                None,
            )
            .await
            .expect("spawn proc mesh");
        let first_hop = proc_mesh
            .range("gpus", 0..1)
            .expect("first proc-mesh slice");
        let second_hop = proc_mesh
            .range("gpus", 1..2)
            .expect("second proc-mesh slice");
        let first_point = first_hop
            .region()
            .extent()
            .point_of_rank(0)
            .expect("first slice has rank zero");
        let second_point = second_hop
            .region()
            .extent()
            .point_of_rank(0)
            .expect("second slice has rank zero");
        let first_proc_addr = first_hop
            .get(0)
            .expect("first proc")
            .proc_addr()
            .to_string();
        let second_proc_addr = second_hop
            .get(0)
            .expect("second proc")
            .proc_addr()
            .to_string();
        assert_ne!(
            first_proc_addr, second_proc_addr,
            "the two hops must target distinct proc addresses",
        );
        assert!(
            persistent_point != first_point && persistent_point != second_point,
            "seeded and assigned cast points must be distinct",
        );

        let (reply, mut replies) = root
            .instance
            .open_port::<testactor::ActorEnvironmentObservation>();
        first_hop
            .spawn_service::<testactor::ActorEnvironmentProbe, _>(
                &root.instance,
                "actor_environment_hop_1",
                &testactor::ActorEnvironmentProbeParams {
                    label: "hop_1".to_string(),
                    reply: reply.bind(),
                    nested: Some((
                        second_hop,
                        "actor_environment_hop_2".to_string(),
                        "hop_2".to_string(),
                    )),
                },
            )
            .await
            .expect("spawn first environment probe");

        let expected = HashMap::from([
            ("hop_1".to_string(), (first_point, first_proc_addr)),
            ("hop_2".to_string(), (second_point, second_proc_addr)),
        ]);
        let mut seen = HashSet::new();
        let reply_deadline = tokio::time::Instant::now() + operation_timeout;
        for _ in 0..2 {
            let observed = tokio::time::timeout_at(reply_deadline, replies.recv())
                .await
                .expect("environment probe reply timed out")
                .expect("environment probe reply port closed");
            let (expected_point, expected_proc_addr) = expected
                .get(&observed.label)
                .unwrap_or_else(|| panic!("unexpected probe label {}", observed.label));
            assert!(
                seen.insert(observed.label.clone()),
                "received duplicate observation from {}",
                observed.label,
            );
            assert_eq!(
                observed.persistent_tag,
                Some(SENTINEL),
                "{} must inherit the persistent tag",
                observed.label,
            );
            assert_eq!(
                observed.constructor_tag,
                Some(SENTINEL),
                "{} constructor must see the persistent tag",
                observed.label,
            );
            assert_eq!(
                observed.stored_point,
                Some(expected_point.clone()),
                "{} must store its caller-shaped construction point",
                observed.label,
            );
            assert_eq!(
                observed.constructor_point,
                Some(expected_point.clone()),
                "{} constructor must see its real rank-local cast point",
                observed.label,
            );
            assert_eq!(
                &observed.proc_addr, expected_proc_addr,
                "{} must run on its requested proc",
                observed.label,
            );
        }
        assert_eq!(seen.len(), expected.len(), "both hops must report");

        hm.shutdown(&root.instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn actor_mesh_wait_started() {
        let instance = testing::instance();
        // The failing mesh reports its rank's failure to its owner. This owner
        // runs no message loop, so the event stays queued instead of failing
        // the test root.
        let owner = instance
            .proc()
            .actor_instance::<testing::TestRootClient>("wait_started_owner")
            .expect("create owner instance");
        let owner = &owner.instance;
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "wait_started", extent!(gpus = 2), None, None)
            .await
            .unwrap();

        let started: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                owner,
                ActorMeshId::instance(Label::strip("started")),
                &(),
                None,
            )
            .unwrap();
        started
            .wait_started(owner)
            .await
            .expect("constructed actors start");

        let failed: ActorMesh<testactor::FailingCreateTestActor> = proc_mesh
            .spawn_with_name(
                owner,
                ActorMeshId::instance(Label::strip("failed")),
                &(),
                None,
            )
            .unwrap();
        let error = failed
            .wait_started(owner)
            .await
            .expect_err("a failed construction ends the wait");
        assert!(
            matches!(error, crate::Error::ActorSpawnError { .. }),
            "unexpected error: {error}"
        );

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn actor_mesh_wait_started_ends_when_its_proc_exits() {
        let instance = testing::instance();
        // The lost actor's supervisor reports to its owner. This owner runs no
        // message loop, so the event stays queued instead of failing the test
        // root.
        let owner = instance
            .proc()
            .actor_instance::<testing::TestRootClient>("exited_owner")
            .expect("create owner instance");
        let owner = &owner.instance;
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(instance, "wait_started_exit", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(
                owner,
                ActorMeshId::instance(Label::strip("exited")),
                &(),
                None,
            )
            .unwrap();
        actor_mesh
            .cast(
                owner,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::ProcessExit(1),
                    send_to_children: false,
                },
            )
            .unwrap();
        // Wait until the actor's status query reports a terminal status:
        // behind the exited proc, the host gateway answers for it.
        let actor = actor_mesh
            .values()
            .next()
            .expect("one actor")
            .actor_addr()
            .clone();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let (reply, rx) = instance.mailbox().open_once_port::<Option<ActorStatus>>();
                actor.status_port().post(
                    instance,
                    StatusMessage::GetStatus {
                        reply: reply.bind(),
                        delivery: None,
                    },
                );
                if let Ok(Ok(Some(status))) =
                    tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
                    && status.is_terminal()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("timed out waiting for the proc to exit");

        let error = tokio::time::timeout(Duration::from_secs(5), actor_mesh.wait_started(owner))
            .await
            .expect("waiting on an actor whose proc exited should end promptly")
            .expect_err("an actor whose proc exited has not started");
        assert!(
            error.to_string().contains("exited with non-zero code 1"),
            "unexpected error: {error}"
        );

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 300)]
    #[cfg(fbcode_build)]
    async fn spawn_shapes_cast_point() {
        const SENTINEL: u64 = 0xD1EC;

        let base = testing::instance();
        let persistent_point = extent!(persistent = 3).point_of_rank(2).unwrap();
        let mut environment = ActorEnvironment::default();
        environment
            .set(testactor::ACTOR_ENVIRONMENT_TEST_TAG, SENTINEL)
            .expect("seed persistent tag");
        environment
            .set(CAST_POINT, persistent_point.clone())
            .expect("seed persistent cast-point collision");
        let root = base
            .proc()
            .actor_instance_in_environment::<testing::TestRootClient>(
                &format!("cast_point_root_{}", Uuid::now_v7()),
                environment,
            )
            .expect("create seeded root instance");

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(
                &root.instance,
                "cast_point_env",
                extent!(gpus = 2),
                None,
                None,
            )
            .await
            .expect("spawn proc mesh");
        let expected: HashMap<_, _> = (0..proc_mesh.region().num_ranks())
            .map(|rank| {
                (
                    proc_mesh.get(rank).expect("proc").proc_addr().to_string(),
                    proc_mesh.region().extent().point_of_rank(rank).unwrap(),
                )
            })
            .collect();
        assert!(
            !expected.values().any(|point| *point == persistent_point),
            "seeded and assigned cast points must be distinct",
        );

        let (reply, mut replies) = root
            .instance
            .open_port::<testactor::ActorEnvironmentObservation>();
        let mut actor_mesh: ActorMesh<testactor::ActorEnvironmentProbe> = proc_mesh
            .spawn_with_name(
                &root.instance,
                ActorMeshId::instance(Label::strip("cast_point_probe")),
                &testactor::ActorEnvironmentProbeParams {
                    label: "cast_point".to_string(),
                    reply: reply.bind(),
                    nested: None,
                },
                None,
            )
            .expect("spawn direct environment probes");

        let mut seen = HashSet::new();
        for _ in 0..expected.len() {
            let observed = tokio::time::timeout(Duration::from_secs(120), replies.recv())
                .await
                .expect("environment probe reply timed out")
                .expect("environment probe reply port closed");
            let expected_point = expected
                .get(&observed.proc_addr)
                .unwrap_or_else(|| panic!("unexpected probe proc {}", observed.proc_addr));
            assert!(
                seen.insert(observed.proc_addr.clone()),
                "received duplicate observation from {}",
                observed.proc_addr,
            );
            assert_eq!(
                observed.constructor_tag,
                Some(SENTINEL),
                "constructor must see the persistent tag"
            );
            assert_eq!(
                observed.constructor_point.as_ref(),
                Some(expected_point),
                "constructor must see its rank-local point, not the caller's"
            );
            assert_eq!(
                observed.stored_point.as_ref(),
                Some(expected_point),
                "instance must store its rank-local point"
            );
        }

        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(&root.instance).await;
        hm.shutdown(&root.instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    /// Reuse a per-proc singleton service across two overlapping proc-mesh views
    /// whose shared proc is renumbered — a whole view and a `gpus` sub-slice, so
    /// the shared proc (gpu 1) is rank 1 in the whole and rank 0 in the slice.
    /// `spawn_service` creates one deduped actor per proc, so the slice must
    /// keep the whole's actor on the shared proc.
    ///
    /// One `host_mesh(1)` fixture drives two uniquely-named scenarios to keep
    /// the harness footprint minimal (one Tokio runtime, one host process, no
    /// process-global config override): reuse whole-then-slice and reuse
    /// slice-then-whole. Each proc's registry dedups by name, so a
    /// renumbered slice returns the whole's actor on the shared proc with no
    /// new actors, in either creation order.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_singleton_service_reuse_over_overlapping_views() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let whole = proc_mesh.deref().clone();
        let slice = proc_mesh.range("gpus", 1..2).unwrap();

        // The slice reuses the whole's actor on the shared proc; no new actors.
        fn assert_shared(
            whole_mesh: &ActorMeshRef<testactor::TestActor>,
            slice_mesh: &ActorMeshRef<testactor::TestActor>,
        ) {
            let whole_ids: HashSet<_> = whole_mesh
                .values()
                .map(|actor_ref| actor_ref.actor_addr().id().clone())
                .collect();
            let slice_ids: HashSet<_> = slice_mesh
                .values()
                .map(|actor_ref| actor_ref.actor_addr().id().clone())
                .collect();
            assert_eq!(whole_ids.len(), 2, "whole view spans two procs");
            assert_eq!(slice_ids.len(), 1, "slice spans one proc");
            assert!(
                slice_ids.is_subset(&whole_ids),
                "slice reuses the shared proc's actor: {slice_ids:?} vs {whole_ids:?}",
            );
            assert_eq!(
                whole_ids.union(&slice_ids).count(),
                2,
                "no new actors created for the overlapping slice",
            );
        }

        // Scenario 1: spawn over the whole, then reuse over the renumbered slice.
        let w1 = whole
            .spawn_service::<testactor::TestActor, _>(instance, "svc_whole_first", &())
            .await
            .unwrap();
        let s1 = slice
            .spawn_service::<testactor::TestActor, _>(instance, "svc_whole_first", &())
            .await
            .unwrap();
        assert_shared(&w1, &s1);
        testactor::assert_casting_correctness(&s1, instance, None).await;

        // Scenario 2: spawn over the slice first, then reuse over the whole.
        let s2 = slice
            .spawn_service::<testactor::TestActor, _>(instance, "svc_slice_first", &())
            .await
            .unwrap();
        let w2 = whole
            .spawn_service::<testactor::TestActor, _>(instance, "svc_slice_first", &())
            .await
            .unwrap();
        assert_shared(&w2, &s2);
        testactor::assert_casting_correctness(&w2, instance, None).await;

        hm.shutdown(instance)
            .await
            .expect("host mesh shutdown should complete");
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_actor_casting() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(120),
        );
        execute_spawn_actor().await;
    }

    /// Spawn an actor mesh, then do a random number of casts to bump the seq
    /// numbers for all actors participating in the cast. This avoids the test
    /// mistakenly passing.
    #[cfg(fbcode_build)]
    async fn spawn_for_seq_test(
        cx: &Instance<testing::TestRootClient>,
        proc_mesh: &super::ProcMeshRef,
    ) -> ActorMesh<testactor::TestActor> {
        let actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh.spawn(cx, "test", &()).unwrap();

        let instance = cx
            .proc()
            .client(&format!("random_casts_{}", Uuid::now_v7()));
        let n = 1;
        for _ in 0..n {
            actor_mesh.cast(&instance, ()).unwrap();
        }
        println!(
            "did {} casts with sequencer session id {}",
            n,
            instance.sequencer().session_id()
        );
        actor_mesh
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_seq_from_same_sender_to_different_meshes() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        hyperactor_telemetry::initialize_logging_for_test();
        let instance = testing::instance();
        let session_id = instance.sequencer().session_id();

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let proc_mesh_ref = proc_mesh.deref();

        // Sequence numbers are scoped based on the (client, dest) pair.
        // So casts to different meshes from the same client instance would
        // result in seq 1 for all casts.
        let handles = (0..3)
            .map(|_| {
                let proc_mesh_ref_clone = proc_mesh_ref.clone();
                tokio::spawn(async move {
                    let actor_mesh = spawn_for_seq_test(instance, &proc_mesh_ref_clone).await;
                    let expected_seqs = vec![1; 2];
                    testactor::assert_casting_correctness(
                        &actor_mesh.actor_mesh_ref(),
                        instance,
                        Some((session_id, expected_seqs)),
                    )
                    .await;
                })
            })
            .collect::<Vec<_>>();
        futures::future::join_all(handles).await;

        let _ = hm.shutdown(instance).await;
    }

    /// Verify that the seq numbers are assigned correctly when we cast to
    /// different views of the same root mesh.
    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_seq_from_same_sender_to_different_views() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        hyperactor_telemetry::initialize_logging_for_test();

        let instance = testing::instance();
        let session_id = instance.sequencer().session_id();

        let mut hm = testing::host_mesh(3).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();

        let actor_mesh = spawn_for_seq_test(instance, &proc_mesh).await;

        // First cast. The seq should be 1 for all actors.
        let expected_seqs = vec![1; 3];
        testactor::assert_casting_correctness(
            &actor_mesh.actor_mesh_ref(),
            instance,
            Some((session_id, expected_seqs)),
        )
        .await;

        // Verify casting to the sliced actor mesh
        let sliced_actor_mesh = actor_mesh.range("hosts", 1..3).unwrap();
        // Second cast. The seq should be 2 for actors in the sliced mesh.
        let expected_seqs = vec![2; 2];
        testactor::assert_casting_correctness(
            &sliced_actor_mesh.clone(),
            instance,
            Some((session_id, expected_seqs)),
        )
        .await;

        // Verify casting to a different sliced actor mesh
        let sliced_actor_mesh = actor_mesh.range("hosts", 0..2).unwrap();
        // For actors in the previous sliced mesh, the seq should be 3 since
        // this is the third cast for them. For other actors, the seq should
        // be 2.
        let expected_seqs = vec![2, 3];
        testactor::assert_casting_correctness(
            &sliced_actor_mesh.clone(),
            instance,
            Some((session_id, expected_seqs)),
        )
        .await;

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_seq_from_different_senders() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        hyperactor_telemetry::initialize_logging_for_test();

        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;

        let proc = Proc::direct(ChannelTransport::Unix.any(), "test_0".to_string()).unwrap();
        let instance = proc
            .actor_instance::<testing::TestRootClient>("test_client")
            .unwrap()
            .instance;
        let first_instance = proc
            .actor_instance::<testing::TestRootClient>("first_client")
            .unwrap()
            .instance;
        let second_instance = proc
            .actor_instance::<testing::TestRootClient>("second_client")
            .unwrap()
            .instance;
        let third_instance = proc
            .actor_instance::<testing::TestRootClient>("third_client")
            .unwrap()
            .instance;

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();

        let actor_mesh = spawn_for_seq_test(&instance, &proc_mesh).await;

        // Sequence numbers are calculated based on the sequencer, i.e. the
        // client name. So three casts would result in seq 1 for all actors.
        for inst in [&first_instance, &second_instance, &third_instance] {
            let expected_seqs = vec![1; 2];
            let session_id = inst.sequencer().session_id();
            testactor::assert_casting_correctness(
                &actor_mesh.actor_mesh_ref(),
                inst,
                Some((session_id, expected_seqs)),
            )
            .await;
        }

        let _ = hm.shutdown(&instance).await;
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_failing_actor_spawn_reports_via_supervision() {
        hyperactor_telemetry::initialize_logging(hyperactor_telemetry::DefaultTelemetryClock {});

        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let mut actor_mesh: ActorMesh<testactor::FailingCreateTestActor> = proc_mesh
            .spawn(instance, "testfail", &())
            .expect("spawn returns before remote initialization");

        let failure = tokio::time::timeout(
            Duration::from_secs(30),
            actor_mesh.next_supervision_event(instance),
        )
        .await
        .expect("timed out waiting for init failure supervision event");
        assert_eq!(
            failure.actor_mesh_name,
            Some(actor_mesh.id().to_string()),
            "init failure should name the spawned mesh"
        );
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert!(
            failure.event.actor_status.is_failed(),
            "init failure should report a failed status, got {}",
            failure.event.actor_status
        );

        actor_mesh.stop("test complete".to_string());
        actor_mesh.wait_for_terminal(instance).await;
        let _ = hm.shutdown(instance).await;
    }

    #[cfg(fbcode_build)]
    #[assert_no_process_leak]
    #[tokio::test]
    async fn test_failing_spawn_service() {
        hyperactor_telemetry::initialize_logging(hyperactor_telemetry::DefaultTelemetryClock {});

        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        // A service whose construction fails surfaces as a typed terminal
        // error, and the registry caches it: a second ensure fails the same
        // way instead of respawning (SVC-3).
        for attempt in ["first", "second"] {
            let err = proc_mesh
                .spawn_service::<testactor::FailingCreateTestActor, _>(
                    instance,
                    "testfail_service",
                    &(),
                )
                .await
                .unwrap_err();
            match err {
                crate::Error::ServiceError {
                    rank: 0,
                    error: ServiceError::Terminal { status, .. },
                } => assert!(
                    status.is_failed() && status.to_string().contains("test failure"),
                    "{attempt} ensure should report the construction failure: {status}"
                ),
                other => panic!("{attempt} ensure: expected a terminal service error, got {other}"),
            }
        }

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_spawn_on_proc_mesh_slice_only_spawns_slice_members() {
        let config = hyperactor_config::global::lock();
        let _timeout = config.override_key(
            hyperactor::config::ACTOR_MONITOR_REQUEST_TIMEOUT,
            Duration::from_secs(1),
        );
        let instance = testing::instance();

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 2), None, None)
            .await
            .unwrap();
        let host1 = proc_mesh.range("hosts", 1..2).unwrap();
        let actor_name = crate::mesh_id::ActorMeshId::instance(
            hyperactor::id::Label::new("slice_only").unwrap(),
        );

        let actor_mesh = host1
            .spawn_with_name::<testactor::TestActor, _>(instance, actor_name.clone(), &(), None)
            .unwrap();
        assert_eq!(actor_mesh.region(), host1.region());
        testactor::assert_casting_correctness(&actor_mesh.actor_mesh_ref(), instance, None).await;

        let excluded = proc_mesh.range("hosts", 0..1).unwrap();
        for proc in excluded.proc_ids() {
            let monitor = hyperactor::ActorMonitor::spawn_persistent(
                instance,
                proc.actor_addr_uid(actor_name.uid().clone()),
            );
            let failure = tokio::time::timeout(
                Duration::from_secs(20),
                monitor.guard(std::future::pending::<()>()),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert!(matches!(
                failure,
                hyperactor::monitor::MonitorFailure::StatusRequestTimedOut { .. }
                    | hyperactor::monitor::MonitorFailure::ActorGone { .. }
            ));
        }

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_spawn_empty_mesh_rejected() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let procs = hm
            .spawn(instance, "empty", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let empty = ndslice::view::RankedSliceable::sliced(
            procs.deref(),
            extent!(hosts = 1, gpus = 0).into(),
        );
        let error = empty
            .spawn::<testactor::TestActor, _>(instance, "empty_actor", &())
            .unwrap_err();
        assert!(matches!(error, crate::Error::ConfigurationError(_)));
        hm.shutdown(instance).await.unwrap();
    }

    /// `proc_states` must resolve exactly the procs of the (possibly sliced)
    /// mesh it is called on — gpu-dim slices, host-dim slices, and
    /// slice-of-slice — rather than re-deriving a dense `0..n` from per-host
    /// counts or from the recipient's stamped (sliced-ordinal) rank.
    #[cfg(fbcode_build)]
    async fn assert_proc_states_match_slice<C: hyperactor::context::Actor>(
        mesh: &super::ProcMeshRef,
        cx: &C,
    ) {
        // The slice's own procs, by their original global rank.
        let mut expected: Vec<usize> = mesh.ranks.iter().map(|r| r.create_rank).collect();
        expected.sort();

        let states = mesh
            .states(cx, None)
            .await
            .unwrap()
            .expect("host-backed mesh yields Some");

        assert_eq!(states.extent(), mesh.extent());

        let mut got: Vec<usize> = states
            .values()
            .map(|s| {
                assert!(
                    !matches!(
                        s.status,
                        Status::NotExist | Status::Failed(_) | Status::Timeout(_)
                    ),
                    "rank should resolve to a live proc, got status {:?}",
                    s.status
                );
                s.state.expect("live proc carries ProcState").create_rank
            })
            .collect();

        got.sort();

        assert_eq!(
            got, expected,
            "proc_states must return exactly this (sub)mesh's procs"
        );
    }

    #[async_timed_test(timeout_secs = 60)]
    #[cfg(fbcode_build)]
    async fn test_proc_states_on_sliced_mesh() {
        let instance = testing::instance();
        let mut hm = testing::host_mesh(2).await;
        // 2 hosts x 4 gpus, host-major: global rank = host * 4 + gpu.
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 4), None, None)
            .await
            .unwrap();

        // Full mesh: ranks 0..8.
        assert_proc_states_match_slice(&proc_mesh, instance).await;
        // gpu-dim slice (gpus 2..4): ranks {2,3,6,7} — the original mis-derivation.
        assert_proc_states_match_slice(&proc_mesh.range("gpus", 2..4).unwrap(), instance).await;
        // host-dim slice (host 1): ranks {4,5,6,7} — the stamped-ordinal trap.
        assert_proc_states_match_slice(&proc_mesh.range("hosts", 1..2).unwrap(), instance).await;
        // slice-of-slice (host 1, gpus 2..4): ranks {6,7} — pins base-rank composition.
        assert_proc_states_match_slice(
            &proc_mesh
                .range("gpus", 2..4)
                .unwrap()
                .range("hosts", 1..2)
                .unwrap(),
            instance,
        )
        .await;

        let _ = hm.shutdown(instance).await;
    }

    #[test]
    fn test_python_class_from_supervision_name() {
        use super::python_class_from_supervision_name;

        assert_eq!(
            python_class_from_supervision_name("instance0.<my_module.MyWorker test_mesh>"),
            Some("Python<MyWorker>".to_string()),
        );
        assert_eq!(
            python_class_from_supervision_name(
                "instance0.<package.submodule.TrainingActor mesh_0>"
            ),
            Some("Python<TrainingActor>".to_string()),
        );
        // No angle brackets — not a Python supervision name.
        assert_eq!(python_class_from_supervision_name("plain_name"), None,);
        // Malformed: missing dot-qualified class name.
        assert_eq!(
            python_class_from_supervision_name("instance0.<NoModule mesh>"),
            None,
        );
    }

    // Compile-only proof that `spawn_service` does NOT require
    // `C::A: Handler<MeshFailure>`: services are supervised by the host
    // owner, not the caller, so no owner sink exists. This generic wrapper
    // omits that bound and still
    // type-checks. (Generic fn bodies are type-checked at definition, so
    // this holds without ever being called.)
    #[allow(dead_code)]
    async fn _spawn_service_needs_no_mesh_failure_handler<A, C>(
        pm: &super::ProcMeshRef,
        cx: &C,
        name: &str,
        params: &A::Params,
    ) -> crate::Result<crate::ActorMeshRef<A>>
    where
        A: hyperactor::RemoteSpawn,
        A::Params: hyperactor::RemoteMessage,
        C: hyperactor::context::Actor,
    {
        pm.spawn_service::<A, C>(cx, name, params).await
    }

    #[cfg(fbcode_build)]
    async fn execute_spawn_service() {
        hyperactor_telemetry::initialize_logging(hyperactor_telemetry::DefaultTelemetryClock {});

        let instance = testing::instance();

        let mut hm = testing::host_mesh(2).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();

        // A service mesh is a non-owning ref with no stop authority.
        // Concurrent ensures with the same name and spec join one
        // creation (SVC-1), and a later ensure returns the same actors.
        let (service, concurrent) = tokio::join!(
            proc_mesh.spawn_service::<testactor::TestActor, _>(instance, "svc_proc_owned", &()),
            proc_mesh.spawn_service::<testactor::TestActor, _>(instance, "svc_proc_owned", &()),
        );
        let (service, concurrent) = (service.unwrap(), concurrent.unwrap());
        let again = proc_mesh
            .spawn_service::<testactor::TestActor, _>(instance, "svc_proc_owned", &())
            .await
            .unwrap();
        let addrs = |mesh: &ActorMeshRef<testactor::TestActor>| {
            mesh.values()
                .map(|actor| actor.actor_addr().clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            addrs(&service),
            addrs(&concurrent),
            "concurrent ensures share the same per-proc actors",
        );
        assert_eq!(
            addrs(&service),
            addrs(&again),
            "a later ensure reuses the same per-proc actors",
        );
        testactor::assert_casting_correctness(&service, instance, None).await;

        let _ = hm.shutdown(instance).await;
    }

    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_service_returns_non_owning_ref() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let _guard2 = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(120),
        );
        execute_spawn_service().await;
    }
    /// The first request for a singleton comes from an actor (an
    /// `ActorEnvironmentProbe` whose `init` ensures the service on the same
    /// proc mesh). Stopping that requester must not stop the singleton: a
    /// later ensure from the client returns the same actor, and no new
    /// service actor is created (creation would post a fresh observation
    /// from its `init`).
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_service_survives_first_requester_stop() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let proc_mesh_ref = proc_mesh.deref().clone();

        let (reply, mut replies) = instance
            .mailbox()
            .open_port::<testactor::ActorEnvironmentObservation>();
        let service_params = testactor::ActorEnvironmentProbeParams {
            label: "service".to_string(),
            reply: reply.bind(),
            nested: None,
        };
        let mut requester = proc_mesh
            .spawn::<testactor::ActorEnvironmentProbe, _>(
                &instance,
                "service_first_requester",
                &testactor::ActorEnvironmentProbeParams {
                    label: "requester".to_string(),
                    reply: reply.bind(),
                    nested: Some((
                        proc_mesh_ref.clone(),
                        "svc_requester_stops".to_string(),
                        "service".to_string(),
                    )),
                },
            )
            .unwrap();

        // The requester's own observation, then the singleton's (posted by
        // its `init` when the requester's nested ensure creates it).
        let mut labels = Vec::new();
        for _ in 0..2 {
            let observed = tokio::time::timeout(Duration::from_secs(30), replies.recv())
                .await
                .expect("probe observation timed out")
                .unwrap();
            labels.push(observed.label);
        }
        labels.sort();
        assert_eq!(labels, vec!["requester".to_string(), "service".to_string()]);

        // Stop the first requester. The singleton it created is owned by
        // its proc and must persist.
        requester.stop("requester done".to_string());
        requester.wait_for_terminal(&instance).await;

        let service = proc_mesh
            .spawn_service::<testactor::ActorEnvironmentProbe, _>(
                &instance,
                "svc_requester_stops",
                &service_params,
            )
            .await
            .unwrap();
        let expected = proc_mesh
            .get(0)
            .unwrap()
            .proc_addr()
            .actor_addr("svc_requester_stops");
        assert_eq!(
            service
                .values()
                .map(|actor| actor.actor_addr().clone())
                .collect::<Vec<_>>(),
            vec![expected],
            "the singleton keeps its reserved address after its requester stops",
        );
        // No recreation: a fresh service actor would post another
        // observation from `init`.
        assert!(
            tokio::time::timeout(Duration::from_millis(500), replies.recv())
                .await
                .is_err(),
            "the singleton must not be recreated after its requester stops",
        );

        let _ = hm.shutdown(&instance).await;
    }

    /// A second ensure for the same (proc, name) with a different actor
    /// type is a typed conflict (SVC-2), not a silent reuse of the first
    /// caller's actor.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_service_conflicting_spec() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();

        proc_mesh
            .spawn_service::<testactor::TestActor, _>(&instance, "svc_conflict", &())
            .await
            .unwrap();
        let err = proc_mesh
            .spawn_service::<testactor::FailingCreateTestActor, _>(&instance, "svc_conflict", &())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                crate::Error::ServiceError {
                    rank: 0,
                    error: ServiceError::ConflictingSpec { .. },
                }
            ),
            "a different actor type for the same name must conflict: {err}",
        );

        let _ = hm.shutdown(&instance).await;
    }

    /// A running service that fails becomes terminal (SVC-3): later ensures
    /// return its terminal status instead of a dead address or a respawn.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_service_failed_service_is_terminal() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let instance = testing::instance();
        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();

        let service = proc_mesh
            .spawn_service::<testactor::TestActor, _>(&instance, "svc_fails", &())
            .await
            .unwrap();
        service
            .cast(
                &instance,
                testactor::CauseSupervisionEvent {
                    kind: testactor::SupervisionEventType::Panic,
                    send_to_children: false,
                },
            )
            .unwrap();

        // The failure reaches the registry asynchronously; ensure until it
        // has been recorded.
        let status = loop {
            match proc_mesh
                .spawn_service::<testactor::TestActor, _>(&instance, "svc_fails", &())
                .await
            {
                Ok(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                Err(crate::Error::ServiceError {
                    error: ServiceError::Terminal { status, .. },
                    ..
                }) => break status,
                Err(other) => panic!("expected a terminal service error, got {other}"),
            }
        };
        assert!(
            status.is_failed(),
            "a panicked service is terminal as failed: {status}"
        );

        let _ = hm.shutdown(&instance).await;
    }

    /// Destroying and recreating the host yields a new singleton: the
    /// service on the recreated host has a different address (its procs are
    /// new) and is created fresh by the new proc's registry.
    #[async_timed_test(timeout_secs = 120)]
    #[cfg(fbcode_build)]
    async fn test_spawn_service_host_recreate_new_singleton() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(120));
        let instance = testing::instance();

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let first = proc_mesh
            .spawn_service::<testactor::TestActor, _>(&instance, "svc_recreate", &())
            .await
            .unwrap();
        let first_addr = first.values().next().unwrap().actor_addr().clone();
        hm.shutdown(&instance).await.unwrap();

        let mut hm = testing::host_mesh(1).await;
        let proc_mesh = hm
            .spawn(&instance, "test", extent!(gpus = 1), None, None)
            .await
            .unwrap();
        let second = proc_mesh
            .spawn_service::<testactor::TestActor, _>(&instance, "svc_recreate", &())
            .await
            .unwrap();
        let second_addr = second.values().next().unwrap().actor_addr().clone();
        assert_ne!(
            first_addr, second_addr,
            "a recreated host must produce a new singleton, not resurrect the old one",
        );
        testactor::assert_casting_correctness(&second, &instance, None).await;

        let _ = hm.shutdown(&instance).await;
    }
}
