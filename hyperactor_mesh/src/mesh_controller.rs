/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::time::SystemTime;

use async_trait::async_trait;
use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor::RemoteEndpoint as _;
use hyperactor::actor::ActorError;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::Referable;
use hyperactor::actor::handle_delivery_failure_event;
use hyperactor::actor::handle_undeliverable_message;
use hyperactor::context;
use hyperactor::kv_pairs;
use hyperactor::mailbox::MessageEnvelope;
use hyperactor::mailbox::RemoteMessage;
use hyperactor::mailbox::Undeliverable;
use hyperactor::mailbox::UndeliverableReason;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::Flattrs;
use hyperactor_config::attrs::declare_attrs;
use hyperactor_telemetry::declare_static_counter;
use ndslice::ViewExt;
use ndslice::view::CollectMeshExt;
use ndslice::view::Point;
use ndslice::view::Ranked;
use opentelemetry::metrics::Counter;
use serde::Deserialize;
use serde::Serialize;
use tokio::time::Duration;
use typeuri::Named;

use crate::ValueMesh;
use crate::actor_mesh::ActorMeshRef;
use crate::bootstrap::ProcStatus;
use crate::casting::CAST_ACTOR_MESH_ID;
use crate::casting::update_undeliverable_envelope_for_casting;
use crate::host_mesh::host_agent::ProcState;
use crate::mesh_id::ResourceId;
use crate::proc_agent::ActorState;
use crate::proc_agent::MESH_ORPHAN_TIMEOUT;
use crate::proc_mesh::ProcMeshRef;
use crate::resource;
use crate::supervision::MeshFailure;
use crate::supervision::ProcFailure;
use crate::supervision::Unhealthy;

/// Actor name for `ActorMeshController` when spawned as a named child.
pub const ACTOR_MESH_CONTROLLER_NAME: &str = "actor_mesh_controller";

declare_attrs! {
    /// Time between checks of actor states to create supervision events for
    /// owners. The longer this is, the longer it will take to detect a failure
    /// and report it to all subscribers; however, shorter intervals will send
    /// more frequent messages and heartbeats just to see everything is still running.
    /// The default is chosen to balance these two objectives.
    /// This also controls how frequently the healthy heartbeat is sent out to
    /// subscribers if there are no failures encountered.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_SUPERVISION_POLL_FREQUENCY".to_string()),
        None,
    ))
    pub attr SUPERVISION_POLL_FREQUENCY: Duration = Duration::from_secs(10);
}

declare_static_counter!(
    ACTOR_MESH_CONTROLLER_SUPERVISION_STALLS,
    "actor.actor_mesh_controller.num_stalls"
);

declare_static_counter!(
    PROC_MESH_CONTROLLER_SUPERVISION_STALLS,
    "actor.proc_mesh_controller.num_stalls"
);

/// Aggregated health and subscriber bookkeeping for a single
/// `ResourceController`. Tracks the most recently observed status of every
/// rank in the controlled mesh, the latched unhealthy event (if any), the
/// owner port (notified on failures), and the set of streaming subscribers
/// (notified on both stop and failure events). The generation counter on
/// each status entry provides last-writer-wins ordering between streamed
/// and polled updates.
#[derive(Debug)]
pub struct HealthState {
    /// The status of each rank in the controlled mesh, paired with the
    /// generation counter from the most recent update. The generation is
    /// used for last-writer-wins ordering between streamed and polled updates.
    statuses: HashMap<Point, (resource::Status, u64)>,
    /// The latched unhealthy event for the mesh, if any. Once set, this is
    /// surfaced to new subscribers on subscribe and to `GetState` callers.
    unhealthy_event: Option<Unhealthy>,
    /// Per-rank supervision events for ranks that have crashed. Used to build
    /// region-scoped failure reports.
    crashed_ranks: HashMap<usize, ActorSupervisionEvent>,
    /// The single owner of the controlled mesh, notified on failure events
    /// (but not on clean stops).
    owner: Option<hyperactor::PortRef<MeshFailure>>,
    /// Streaming subscribers, notified on both stop and failure events as
    /// well as periodic heartbeats.
    subscribers: HashSet<hyperactor::PortRef<Option<MeshFailure>>>,
}

impl HealthState {
    fn new(
        statuses: HashMap<Point, resource::Status>,
        owner: Option<hyperactor::PortRef<MeshFailure>>,
    ) -> Self {
        Self {
            statuses: statuses
                .into_iter()
                .map(|(point, status)| (point, (status, 0)))
                .collect(),
            unhealthy_event: None,
            crashed_ranks: HashMap::new(),
            owner,
            subscribers: HashSet::new(),
        }
    }

    /// Try to update the status at `point`. Returns `true` if the status
    /// was newly inserted or changed; `false` if dominated by a higher
    /// generation or unchanged.
    fn maybe_update(&mut self, point: Point, status: resource::Status, generation: u64) -> bool {
        use std::collections::hash_map::Entry;
        match self.statuses.entry(point) {
            Entry::Occupied(mut entry) => {
                let (old_status, old_gen) = entry.get();
                // Once a resource enters a terminating state (including Stopping),
                // its status is frozen — later updates are ignored.
                if old_status.is_terminating() || *old_gen > generation {
                    return false;
                }
                let changed = *old_status != status;
                *entry.get_mut() = (status, generation);
                changed
            }
            Entry::Vacant(entry) => {
                entry.insert((status, generation));
                true
            }
        }
    }

    /// True when every tracked rank has reached a terminating status.
    fn all_terminating(&self) -> bool {
        self.statuses.values().all(|(s, _)| s.is_terminating())
    }

    /// True when at least one tracked rank has reached a terminating status.
    fn any_terminating(&self) -> bool {
        self.statuses.values().any(|(s, _)| s.is_terminating())
    }

    /// The lowest rank that has not yet consumed one terminal state slot.
    fn first_non_terminating_rank(&self) -> Option<usize> {
        self.statuses
            .iter()
            .filter(|(_, (status, _))| !status.is_terminating())
            .map(|(point, _)| point.rank())
            .min()
    }

    /// Mark `rank` with a terminal status. Returns `true` only if this rank
    /// was not already terminal.
    fn mark_rank_terminating(&mut self, rank: usize, status: resource::Status) -> bool {
        assert!(status.is_terminating(), "rank status must be terminating");
        let point = self
            .statuses
            .keys()
            .find(|point| point.rank() == rank)
            .cloned()
            .unwrap_or_else(|| panic!("rank {rank} is not tracked by health state"));
        self.maybe_update(point, status, u64::MAX)
    }

    /// Apply status updates from polled resource states and invoke `on_change`
    /// for each rank whose status actually changed. The `Point` passed to
    /// `on_change` is the rank in the *current* (possibly sliced) view — the
    /// same key used to update health state — so callers position notifications
    /// by it rather than by the payload's first-creation rank. Returns `true`
    /// if `on_change` reported at least one notification (used to decide whether
    /// a heartbeat is needed).
    pub(crate) fn apply_updates_and_notify<S: Clone + 'static>(
        &mut self,
        states: &ValueMesh<resource::State<S>>,
        mut on_change: impl FnMut(Point, resource::State<S>, &mut HealthState) -> bool,
    ) -> bool {
        let mut did_notify = false;
        for (point, state) in states.iter() {
            let status = state.status.clone();
            let generation = state.generation;
            if self.maybe_update(point.clone(), status, generation) && on_change(point, state, self)
            {
                did_notify = true;
            }
        }
        did_notify
    }
}

/// Outcome of the mesh-specific polling phase inside `CheckState`.
pub enum PollResult {
    /// An error or early condition was handled internally; just reschedule.
    Reschedule,
    /// A terminal polling failure was reported; stop periodic polling.
    StopMonitoring,
    /// States were polled and processed. `did_notify` is true if at least
    /// one subscriber/owner notification was sent.
    Processed { did_notify: bool },
}

/// Compute the keepalive expiry from `MESH_ORPHAN_TIMEOUT`, or `None` if
/// the timeout is disabled.
fn compute_keepalive() -> Option<SystemTime> {
    hyperactor_config::global::get(MESH_ORPHAN_TIMEOUT).map(|d| SystemTime::now() + d)
}

/// Subscribe me to updates about a mesh. If a duplicate is subscribed, only a single
/// message is sent.
/// Will send None if there are no failures on the mesh periodically. This guarantees
/// the listener that the controller is still alive. Make sure to filter such events
/// out as not useful.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct Subscribe(pub hyperactor::PortRef<Option<MeshFailure>>);
wirevalue::register_type!(Subscribe);

/// Unsubscribe me to future updates about a mesh. Should be the same port used in
/// the Subscribe message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct Unsubscribe(pub hyperactor::PortRef<Option<MeshFailure>>);
wirevalue::register_type!(Unsubscribe);

/// Query the number of active supervision subscribers on this controller.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct GetSubscriberCount(pub hyperactor::PortRef<usize>);
wirevalue::register_type!(GetSubscriberCount);

/// Check state of the actors in the mesh. This is used as a self message to
/// periodically check.
/// Stores the next time we expect to start running a check state message.
/// Used to check for stalls in message handling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Named)]
pub struct CheckState(pub SystemTime);
wirevalue::register_type!(CheckState);

declare_attrs! {
    /// If present in a message header, the message is from a mesh supervision
    /// source to a subscriber and can be safely dropped if it is returned as
    /// undeliverable.
    pub attr ACTOR_MESH_SUBSCRIBER_MESSAGE: bool;
}

fn send_subscriber_message(
    cx: &impl context::Actor,
    subscriber: &hyperactor::PortRef<Option<MeshFailure>>,
    message: MeshFailure,
) {
    let mut headers = Flattrs::new();
    headers.set(ACTOR_MESH_SUBSCRIBER_MESSAGE, true);
    subscriber.post_with_headers(cx, headers, Some(message.clone()));
    tracing::info!(event = %message, "sent supervision failure message to subscriber {}", subscriber.port_addr());
}

/// Like send_state_change, but when there was no state change that occurred.
/// Will send a None message to subscribers, and there is no state to change.
/// Is not sent to the owner, because the owner is only watching for failures.
/// Should be called once every so often so subscribers can discern the difference
/// between "no messages because no errors" and "no messages because controller died".
/// Without sending these hearbeats, subscribers will assume the mesh is dead.
fn send_heartbeat(cx: &impl context::Actor, health_state: &HealthState) {
    tracing::debug!(
        num_subscribers = health_state.subscribers.len(),
        "sending heartbeat to subscribers",
    );

    for subscriber in health_state.subscribers.iter() {
        let mut headers = Flattrs::new();
        headers.set(ACTOR_MESH_SUBSCRIBER_MESSAGE, true);
        subscriber.post_with_headers(cx, headers, None);
    }
}

/// Sends a MeshFailure to the owner and subscribers of this mesh,
/// and changes the health state stored unhealthy_event.
/// Owners are sent a message only for Failure events, not for Stopped events.
/// Subscribers are sent both Stopped and Failure events.
fn send_state_change(
    cx: &impl context::Actor,
    rank: usize,
    event: ActorSupervisionEvent,
    mesh_name: &ResourceId,
    is_proc_stopped: bool,
    health_state: &mut HealthState,
) {
    // This does not include the Stopped status, which is a state that occurs when the
    // user calls stop() on a proc or actor mesh.
    let is_failed = event.is_error();
    if is_failed {
        tracing::warn!(
            name = "SupervisionEvent",
            actor_mesh = %mesh_name,
            %event,
            "detected supervision error on monitored mesh: name={mesh_name}",
        );
    } else {
        tracing::debug!(
            name = "SupervisionEvent",
            actor_mesh = %mesh_name,
            %event,
            "detected non-error supervision event on monitored mesh: name={mesh_name}",
        );
    }

    let failure_message = MeshFailure {
        actor_mesh_name: Some(mesh_name.to_string()),
        event: event.clone(),
        crashed_ranks: vec![rank],
        // MFCA-1/MFCA-2: stamp this controller's id so the owner attributes the
        // failure by controller, whatever the event subject is.
        reporting_controller: Some(cx.instance().self_addr().id().clone()),
    };
    health_state.crashed_ranks.insert(rank, event.clone());
    health_state.unhealthy_event = Some(if is_proc_stopped {
        Unhealthy::StreamClosed(failure_message.clone())
    } else {
        Unhealthy::Crashed(failure_message.clone())
    });
    // Send a notification to the owning actor of this mesh, if there is one.
    // Don't send a message to the owner for non-failure events such as "stopped".
    // Those events are always initiated by the owner, who don't need to be
    // told that they were stopped.
    if is_failed && let Some(owner) = &health_state.owner {
        owner.post(cx, failure_message.clone());
        tracing::info!(actor_mesh = %mesh_name, %event, "sent supervision failure message to owner {}", owner.port_addr());
    }
    // Subscribers get all messages, even for non-failures like Stopped, because
    // they need to know if the owner stopped the mesh.
    for subscriber in health_state.subscribers.iter() {
        send_subscriber_message(cx, subscriber, failure_message.clone());
    }
}

fn send_poll_failure(
    cx: &impl context::Actor,
    event: ActorSupervisionEvent,
    mesh_name: &ResourceId,
    health_state: &mut HealthState,
) -> PollResult {
    let Some(rank) = health_state.first_non_terminating_rank() else {
        return PollResult::StopMonitoring;
    };
    health_state.mark_rank_terminating(rank, resource::Status::Failed(event.to_string()));
    send_state_change(cx, rank, event, mesh_name, false, health_state);
    PollResult::StopMonitoring
}

fn actor_state_to_supervision_events(
    state: resource::State<ActorState>,
    expected_actor_id: Option<ActorAddr>,
) -> Vec<ActorSupervisionEvent> {
    // Prefer the payload's actor id; fall back to the controller's expected
    // actor at this rank when the payload carries no `ActorState` (a missing or
    // spawn-failed proc), so a failure is still attributed to the right actor.
    let (actor_id, events) = match state.state {
        Some(inner) => (Some(inner.actor_id), inner.supervision_events.clone()),
        None => (expected_actor_id, vec![]),
    };
    if !events.is_empty() {
        return events;
    }
    // No reported events: synthesize one for terminal/failed statuses. Without
    // any actor identity there is nothing to attribute, so emit nothing.
    let Some(actor_id) = actor_id else {
        return vec![];
    };
    match state.status {
        // Killed/stopped/missing/timeout: the actor may not report a Failed
        // status or events, and can't tell us which rank it was.
        resource::Status::NotExist | resource::Status::Stopped | resource::Status::Timeout(_) => {
            vec![ActorSupervisionEvent::new(
                actor_id,
                None,
                ActorStatus::Stopped(
                    format!(
                        "actor status is {}; actor may have been killed",
                        state.status
                    )
                    .to_string(),
                ),
                None,
            )]
        }
        // Failed with no reported event: synthesize one so the failure is not
        // silently swallowed while health is updated.
        resource::Status::Failed(ref reason) => {
            vec![ActorSupervisionEvent::new(
                actor_id,
                None,
                ActorStatus::generic_failure(reason.clone()),
                None,
            )]
        }
        // All other states are successful.
        _ => vec![],
    }
}

/// Map a process-level [`ProcStatus`] to an actor-level [`ActorStatus`].
///
/// When the supervision poll discovers that a process is terminating, this
/// function decides whether to treat it as a clean stop or a failure.
/// Notably, [`ProcStatus::Stopping`] (SIGTERM sent, process not yet exited)
/// is mapped to [`ActorStatus::Stopped`] rather than [`ActorStatus::Failed`]
/// so that a graceful shutdown in progress does not trigger unhandled
/// supervision errors.
pub(crate) fn proc_status_to_actor_status(proc_status: Option<ProcStatus>) -> ActorStatus {
    match proc_status {
        Some(ProcStatus::Stopped { exit_code: 0, .. }) => {
            ActorStatus::Stopped("process exited cleanly".to_string())
        }
        Some(ProcStatus::Stopped {
            exit_code,
            stderr_tail,
        }) => proc_failure(ProcFailure::Exited {
            code: exit_code,
            stderr_tail,
        }),
        Some(ProcStatus::Killed {
            signal,
            core_dumped,
            stderr_tail,
        }) => proc_failure(ProcFailure::Killed {
            signal,
            core_dumped,
            stderr_tail,
        }),
        // Stopping is a transient state during graceful shutdown. Treat it the
        // same as a clean stop rather than a failure.
        Some(ProcStatus::Stopping { .. }) => {
            ActorStatus::Stopped("process is stopping".to_string())
        }
        // Conservatively treat lack of status as stopped
        None => ActorStatus::Stopped("no status received from process".to_string()),
        Some(status) => ActorStatus::generic_failure(format!(
            "the process this actor was running on failed: {status}"
        )),
    }
}

fn proc_failure(failure: ProcFailure) -> ActorStatus {
    ActorStatus::external_failure(failure.to_string(), &failure)
}

fn proc_state_to_actor_status(state: resource::State<ProcState>) -> ActorStatus {
    let actor_status = proc_status_to_actor_status(state.state.and_then(|s| s.proc_status));
    match (state.status, actor_status) {
        (resource::Status::Timeout(timeout), _) => {
            proc_failure(ProcFailure::Unreachable { timeout })
        }
        (resource::Status::Failed(reason), actor_status) if !actor_status.is_failed() => {
            ActorStatus::generic_failure(reason)
        }
        (_, actor_status) => actor_status,
    }
}

/// Log a warning and bump `counter` if the supervision loop is running late.
///
/// "Late" means the current wall-clock time exceeds `expected_time` by more
/// than one full poll interval, i.e. 2x the expected period.
fn check_stall(expected_time: SystemTime, actor_id: &hyperactor::ActorId, counter: &Counter<u64>) {
    let now = SystemTime::now();
    let poll_frequency = hyperactor_config::global::get(SUPERVISION_POLL_FREQUENCY);
    let Ok(mut stalled_by) = now.duration_since(expected_time + poll_frequency) else {
        return;
    };
    // Add back before using, as the addition is only used to avoid logging unless it's
    // stalled by at least one cycle.
    stalled_by += poll_frequency;
    counter.add(
        1,
        // hyperactor_telemetry::Value only supports i64, not u64.
        kv_pairs!("actor_id" => actor_id.to_string(), "stalled_by_seconds" => stalled_by.as_secs() as i64),
    );
    tracing::warn!(
        %actor_id,
        "Handler<CheckState> is stalled by {}",
        humantime::format_duration(stalled_by),
    );
}

/// Mesh-specific behavior required by the generic `ResourceController`.
///
/// Each variant of resource mesh (actor, proc) implements this trait to
/// provide the details that cannot be shared by the generic controller:
/// the state type carried in `resource::State<_>`, how to query or stream
/// that state from the underlying agents, how to stop the resources, and
/// how to notify observers when the state changes.
#[async_trait]
pub trait Controlled: Clone + Debug + Send + Sync + 'static {
    /// Inner payload carried in `resource::State<Self::StateInner>`.
    type StateInner: RemoteMessage + Clone + Debug + 'static;

    /// Counter bumped when the supervision loop detects a stall.
    fn stall_counter() -> &'static Counter<u64>;

    /// The mesh's resource identifier.
    fn id(&self) -> &ResourceId;

    /// The region of ranks in this mesh.
    fn region(&self) -> &ndslice::Region;

    /// Subscribe the given port to positioned state updates from the
    /// underlying agents.
    fn subscribe_to_stream(
        &self,
        cx: &impl context::Actor,
        subscriber: hyperactor::PortRef<resource::RankedState<Self::StateInner>>,
    ) -> anyhow::Result<()>;

    /// Forward a `WaitRankStatus` message to the underlying agents.
    fn forward_wait_rank_status(
        &self,
        cx: &impl context::Actor,
        msg: resource::WaitRankStatus,
    ) -> anyhow::Result<()>;

    /// Mesh-specific polling step for the supervision loop. Implementations
    /// may do pre-checks (such as the actor mesh's proc-aliveness check)
    /// before querying rank states; updates to `health_state` happen
    /// in-place. `supervision_display_name` is used for synthesised
    /// supervision events (e.g., when a proc dies).
    async fn poll_states(
        &self,
        cx: &impl context::Actor,
        supervision_display_name: &str,
        health_state: &mut HealthState,
    ) -> PollResult;

    /// Process a single streamed or polled state. Updates the health state
    /// and notifies owner/subscribers as appropriate. Returns `true` if a
    /// notification was emitted (used to suppress heartbeats).
    fn process_state(
        &self,
        cx: &impl context::Actor,
        state: resource::RankedState<Self::StateInner>,
        health_state: &mut HealthState,
    ) -> bool;

    /// Perform the mesh-specific stop: issue stop messages to the underlying
    /// agents and, where appropriate, update `health_state` and notify
    /// subscribers. The caller has already taken the monitor and logged.
    async fn handle_stop_request(
        &self,
        cx: &impl context::Actor,
        supervision_display_name: &str,
        reason: String,
        health_state: &mut HealthState,
    ) -> anyhow::Result<()>;

    /// Send stop messages for this mesh on controller cleanup (when `Stop`
    /// was not received but the actor is shutting down), without waiting
    /// for per-rank termination.
    fn cleanup_stop(&self, cx: &impl context::Actor, reason: String) -> anyhow::Result<()>;
}

/// Generic controller for a mesh of resources. Actor meshes instantiate this
/// as `ActorMeshController<A> = ResourceController<ActorMeshControlPlane<A>>`.
/// All shared behavior lives here; mesh-specific behavior is delegated through
/// the `Controlled` trait.
///
/// `resource::mesh::Spec<()>` and `resource::mesh::State<()>` (instead of
/// `Spec<T::Spec>` / `State<T::StateInner>`) are used because the
/// controller participates in the mesh `resource` protocol only at the
/// outer layer: callers of `GetState` on the controller want the
/// per-rank statuses and the mesh-wide status that `resource::mesh::State`
/// already carries, not the inner `T::StateInner` payload (which is
/// available rank-by-rank via the
/// `resource::RankedState<T::StateInner>` stream).
/// The unit type is the explicit "no extra payload" choice.
#[hyperactor::export(
    handlers=[
        Subscribe,
        Unsubscribe,
        GetSubscriberCount,
        CheckState,
        resource::WaitRankStatus,
        resource::CreateOrUpdate<resource::mesh::Spec<()>>,
        resource::GetState<resource::mesh::State<()>>,
        resource::Stop,
        resource::RankedState<T::StateInner>,
    ]
)]
pub struct ResourceController<T: Controlled> {
    mesh: T,
    /// Supervision display name used in telemetry and fake supervision
    /// events. If `None`, falls back to `mesh.id()`.
    supervision_display_name: Option<String>,
    /// Shared health state for the monitor and responding to queries.
    health_state: HealthState,
    /// The monitor which continuously runs in the background to refresh
    /// state. If None, the controller has stopped monitoring.
    monitor: Option<()>,
    /// Whether an explicit `Stop` already sent subscribers a whole-mesh
    /// stop event, so cleanup does not send another.
    stop_notified: bool,
}

/// Controller-side state for an actor mesh.
///
/// `ActorMeshRef` is moving toward being a self-contained, serializable mesh
/// descriptor. The controller is the one place that needs both the actor mesh
/// and its backing proc mesh: it streams actor state through proc agents and
/// stops actors through the proc mesh control plane.
pub struct ActorMeshControlPlane<A: Referable> {
    actor_mesh: ActorMeshRef<A>,
    proc_mesh: ProcMeshRef,
}

impl<A: Referable> ActorMeshControlPlane<A> {
    pub(crate) fn new(actor_mesh: ActorMeshRef<A>, proc_mesh: ProcMeshRef) -> Self {
        Self {
            actor_mesh,
            proc_mesh,
        }
    }
}

impl<A: Referable> Clone for ActorMeshControlPlane<A> {
    fn clone(&self) -> Self {
        Self {
            actor_mesh: self.actor_mesh.clone(),
            proc_mesh: self.proc_mesh.clone(),
        }
    }
}

impl<A: Referable> Debug for ActorMeshControlPlane<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorMeshControlPlane")
            .field("actor_mesh", &self.actor_mesh)
            .field("proc_mesh", &self.proc_mesh)
            .finish()
    }
}

impl<A: Referable> Named for ActorMeshControlPlane<A> {
    fn typename() -> &'static str {
        wirevalue::intern_typename!(Self, "hyperactor_mesh::ActorMeshControlPlane<{}>", A)
    }
}

/// Controller for an actor mesh.
pub type ActorMeshController<A> = ResourceController<ActorMeshControlPlane<A>>;

impl<T: Controlled> ResourceController<T> {
    /// Create a new controller over the given mesh.
    pub(crate) fn new(
        mesh: T,
        supervision_display_name: Option<String>,
        owner: Option<hyperactor::PortRef<MeshFailure>>,
        initial_statuses: ValueMesh<resource::Status>,
    ) -> Self {
        Self {
            mesh,
            supervision_display_name,
            health_state: HealthState::new(initial_statuses.iter().collect(), owner),
            monitor: None,
            stop_notified: false,
        }
    }

    /// The display name to use for supervision events and telemetry.
    pub(crate) fn supervision_display_name(&self) -> String {
        self.supervision_display_name
            .clone()
            .unwrap_or_else(|| self.mesh.id().to_string())
    }

    /// Schedule the next `CheckState` self-message if the monitor is active.
    ///
    /// `send_fn` bridges the type gap: the caller passes a closure that
    /// captures the typed `Instance`/`Context` and calls
    /// `post_after`.
    fn schedule_next_check(&self, send_fn: impl FnOnce(CheckState, Duration)) {
        if self.monitor.is_some() {
            let delay = hyperactor_config::global::get(SUPERVISION_POLL_FREQUENCY);
            send_fn(CheckState(SystemTime::now() + delay), delay);
        }
    }

    /// Derive the mesh-level status from health state and monitor presence.
    fn mesh_status(&self) -> resource::Status {
        if let Some(Unhealthy::Crashed(e)) = &self.health_state.unhealthy_event {
            resource::Status::Failed(e.to_string())
        } else if let Some(Unhealthy::StreamClosed(_)) = &self.health_state.unhealthy_event {
            resource::Status::Stopped
        } else if self.monitor.is_none() {
            resource::Status::Stopped
        } else {
            resource::Status::Running
        }
    }

    /// Build and send the `GetState<resource::mesh::State<()>>` response.
    fn handle_get_state_msg(
        &self,
        cx: &impl context::Actor,
        message: resource::GetState<resource::mesh::State<()>>,
    ) -> anyhow::Result<()> {
        let status = self.mesh_status();
        let mut statuses = self
            .health_state
            .statuses
            .iter()
            .map(|(p, (s, _))| (p.clone(), s.clone()))
            .collect::<Vec<_>>();
        statuses.sort_by_key(|(p, _)| p.rank());
        let statuses: ValueMesh<resource::Status> =
            statuses
                .into_iter()
                .map(|(_, s)| s)
                .collect_mesh::<ValueMesh<_>>(self.mesh.region().clone())?;
        let state = resource::mesh::State {
            statuses,
            state: (),
        };
        message.reply.post(
            cx,
            resource::State {
                id: message.id,
                status,
                state: Some(state),
                generation: 0,
                timestamp: SystemTime::now(),
            },
        );
        Ok(())
    }

    /// Drop the monitor if every tracked rank has reached a terminal status.
    fn stop_if_all_terminating(&mut self) {
        if self.health_state.all_terminating() {
            self.monitor.take();
        }
    }

    async fn handle_check_state(
        &mut self,
        cx: &Context<'_, Self>,
        expected_time: SystemTime,
    ) -> anyhow::Result<()>
    where
        resource::State<T::StateInner>: RemoteMessage,
    {
        if self.monitor.is_none() {
            return Ok(());
        }
        check_stall(expected_time, cx.self_addr().id(), T::stall_counter());

        let display = self.supervision_display_name();
        let result = self
            .mesh
            .poll_states(cx, &display, &mut self.health_state)
            .await;

        match result {
            PollResult::Reschedule => {
                self.schedule_next_check(|msg, delay| cx.post_after(cx, msg, delay));
            }
            PollResult::StopMonitoring => {
                self.monitor.take();
            }
            PollResult::Processed { did_notify } => {
                // Suppress heartbeats once any rank is terminating: the mesh is on
                // its way down and subscribers will get a real state-change message
                // for the terminal transition.
                if !did_notify && !self.health_state.any_terminating() {
                    send_heartbeat(cx, &self.health_state);
                }
                if !self.health_state.all_terminating() {
                    self.schedule_next_check(|msg, delay| cx.post_after(cx, msg, delay));
                } else {
                    self.monitor.take();
                }
            }
        }
        Ok(())
    }
}

impl<T: Controlled> Debug for ResourceController<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResourceController")
            .field("mesh", &self.mesh)
            .field("health_state", &self.health_state)
            .field("monitor", &self.monitor)
            .finish()
    }
}

impl<T: Controlled> resource::mesh::Mesh for ResourceController<T> {
    type Spec = ();
    type State = ();
}

#[async_trait]
impl<T: Controlled> Actor for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    fn supervision_is_transparent(&self) -> bool {
        true
    }

    async fn init(&mut self, this: &Instance<Self>) -> Result<(), anyhow::Error> {
        this.set_system();

        // Subscribe to streaming state updates from the underlying agents so
        // the controller receives state changes in real time, complementing
        // the existing polling loop. Must happen before starting the monitor
        // so that the first CheckState does not race the initial StreamState
        // cast.
        //
        // Bind the handler port before handing the `PortRef` to the agent.
        // The later external bind races against `init`, but both calls bind
        // the same well-known handler port and are idempotent. No `.unsplit()`:
        // the subscriber port is split by the cast tree so streamed states
        // reduce up it (see the `StreamState` cast).
        self.mesh.subscribe_to_stream(this, this.port().bind())?;

        // Start the monitor task.
        self.monitor = Some(());
        self.schedule_next_check(|msg, delay| this.post_after(this, msg, delay));

        let owner = if let Some(owner) = &self.health_state.owner {
            owner.to_string()
        } else {
            String::from("None")
        };
        tracing::info!(
            actor_id = %this.self_addr(),
            %owner,
            "started resource controller for {}",
            self.mesh.id()
        );
        Ok(())
    }

    async fn cleanup(
        &mut self,
        this: &Instance<Self>,
        _err: Option<&ActorError>,
    ) -> Result<(), anyhow::Error> {
        if !self.stop_notified {
            let failure = MeshFailure {
                actor_mesh_name: Some(self.mesh.id().to_string()),
                event: ActorSupervisionEvent::new(
                    this.self_addr().clone(),
                    None,
                    ActorStatus::Stopped("resource controller stopped".to_string()),
                    None,
                ),
                crashed_ranks: vec![],
                reporting_controller: Some(this.self_addr().id().clone()),
            };
            for subscriber in &self.health_state.subscribers {
                send_subscriber_message(this, subscriber, failure.clone());
            }
        }
        if self.monitor.take().is_some() {
            tracing::info!(
                actor_id = %this.self_addr(),
                mesh = %self.mesh.id(),
                "starting cleanup for ResourceController, stopping mesh",
            );
            self.mesh
                .cleanup_stop(this, "resource controller cleanup".to_string())?;
        }
        Ok(())
    }

    async fn handle_delivery_failure_event(
        &mut self,
        cx: &Instance<Self>,
        envelope: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        if let Some(returned) = envelope.as_message()
            && returned.headers().get(ACTOR_MESH_SUBSCRIBER_MESSAGE) == Some(true)
        {
            let port = hyperactor::PortRef::<Option<MeshFailure>>::attest(returned.dest().clone());
            if self.health_state.subscribers.remove(&port) {
                tracing::debug!(
                    actor_id = %cx.self_addr(),
                    num_subscribers = self.health_state.subscribers.len(),
                    "removed subscriber {} from mesh controller",
                    port.port_addr()
                );
            }
            return Ok(());
        }
        handle_delivery_failure_event(self, cx, envelope).await
    }

    async fn handle_undeliverable_message(
        &mut self,
        cx: &Instance<Self>,
        reason: UndeliverableReason,
        envelope: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        let envelope = update_undeliverable_envelope_for_casting(envelope);
        let Some(returned) = envelope.as_message() else {
            return handle_undeliverable_message(cx, reason, envelope);
        };
        if returned.headers().get(CAST_ACTOR_MESH_ID).is_some() {
            // A cast message we sent (e.g. StreamState or KeepaliveGetState)
            // was returned by cast routing because it could not be forwarded.
            // This is expected when the network session is broken. Log and
            // continue — the supervision polling loop will detect the failure.
            tracing::warn!(
                actor_id = %cx.self_addr(),
                dest = %returned.dest(),
                "ResourceController: ignoring undeliverable cast message",
            );
            Ok(())
        } else {
            handle_undeliverable_message(cx, reason, envelope)
        }
    }

    async fn handle_invalid_reference(
        &mut self,
        cx: &Instance<Self>,
        invalid: hyperactor::mailbox::InvalidReference,
        envelope: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        let envelope = update_undeliverable_envelope_for_casting(envelope);
        let Some(returned) = envelope.as_message() else {
            return hyperactor::actor::handle_invalid_reference(cx, invalid, envelope);
        };
        if returned.headers().get(CAST_ACTOR_MESH_ID).is_some() {
            tracing::warn!(
                actor_id = %cx.self_addr(),
                dest = %returned.dest(),
                "ResourceController: ignoring undeliverable cast message",
            );
            Ok(())
        } else {
            hyperactor::actor::handle_invalid_reference(cx, invalid, envelope)
        }
    }
}

#[async_trait]
impl<T: Controlled> Handler<Subscribe> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(&mut self, cx: &Context<Self>, message: Subscribe) -> anyhow::Result<()> {
        // If there are any crashed ranks, replay a failure event so the new
        // subscriber learns about the current health state. We send a single
        // message with all crashed ranks so the subscriber's filter can check
        // overlap with its slice region. This avoids the watch-channel
        // coalescing problem (sending per-rank messages would lose all but
        // the last one).
        if let Some(unhealthy) = &self.health_state.unhealthy_event {
            let msg = match unhealthy {
                Unhealthy::StreamClosed(msg) | Unhealthy::Crashed(msg) => msg,
            };
            let mut replay_msg = msg.clone();
            replay_msg.crashed_ranks = self.health_state.crashed_ranks.keys().copied().collect();
            send_subscriber_message(cx, &message.0, replay_msg);
        }
        let port_id = message.0.port_addr().clone();
        if self.health_state.subscribers.insert(message.0) {
            tracing::debug!(
                actor_id = %cx.self_addr(),
                num_subscribers = self.health_state.subscribers.len(),
                "added subscriber {} to mesh controller",
                port_id
            );
        }
        Ok(())
    }
}

#[async_trait]
impl<T: Controlled> Handler<Unsubscribe> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(&mut self, cx: &Context<Self>, message: Unsubscribe) -> anyhow::Result<()> {
        if self.health_state.subscribers.remove(&message.0) {
            tracing::debug!(
                actor_id = %cx.self_addr(),
                num_subscribers = self.health_state.subscribers.len(),
                "removed subscriber {} from mesh controller",
                message.0.port_addr()
            );
        }
        Ok(())
    }
}

#[async_trait]
impl<T: Controlled> Handler<GetSubscriberCount> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: GetSubscriberCount,
    ) -> anyhow::Result<()> {
        message.0.post(cx, self.health_state.subscribers.len());
        Ok(())
    }
}

#[async_trait]
impl<T: Controlled> Handler<resource::CreateOrUpdate<resource::mesh::Spec<()>>>
    for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    /// Currently a no-op as there's nothing to create or update, but allows
    /// `ResourceController` to implement the resource mesh behavior.
    async fn handle(
        &mut self,
        _cx: &Context<Self>,
        _message: resource::CreateOrUpdate<resource::mesh::Spec<()>>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

#[async_trait]
impl<T: Controlled> Handler<resource::GetState<resource::mesh::State<()>>> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: resource::GetState<resource::mesh::State<()>>,
    ) -> anyhow::Result<()> {
        self.handle_get_state_msg(cx, message)
    }
}

#[async_trait]
impl<T: Controlled> Handler<resource::Stop> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(&mut self, cx: &Context<Self>, message: resource::Stop) -> anyhow::Result<()> {
        let mesh_name = self.mesh.id().clone();
        tracing::info!(
            name = "ResourceControllerStatus",
            %mesh_name,
            reason = %message.reason,
            "stopping mesh"
        );
        if self.monitor.take().is_none() {
            tracing::debug!(
                actor_id = %cx.self_addr(),
                %mesh_name,
                "duplicate stop request, mesh is already stopped",
            );
            return Ok(());
        }
        self.stop_notified = true;
        let display = self.supervision_display_name();
        self.mesh
            .handle_stop_request(cx, &display, message.reason, &mut self.health_state)
            .await
    }
}

#[async_trait]
impl<T: Controlled> Handler<resource::WaitRankStatus> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    /// Forward WaitRankStatus to the underlying agents. Each agent replies
    /// directly to the caller's accumulator port when its resource reaches
    /// the requested status.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        msg: resource::WaitRankStatus,
    ) -> anyhow::Result<()> {
        self.mesh.forward_wait_rank_status(cx, msg)
    }
}

#[async_trait]
impl<T: Controlled> Handler<CheckState> for ResourceController<T>
where
    resource::State<T::StateInner>: RemoteMessage,
{
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        CheckState(expected_time): CheckState,
    ) -> Result<(), anyhow::Error> {
        self.handle_check_state(cx, expected_time).await
    }
}

#[async_trait]
impl<T: Controlled> Handler<resource::RankedState<T::StateInner>> for ResourceController<T>
where
    resource::RankedState<T::StateInner>: RemoteMessage,
{
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        state: resource::RankedState<T::StateInner>,
    ) -> anyhow::Result<()> {
        self.mesh.process_state(cx, state, &mut self.health_state);
        self.stop_if_all_terminating();
        Ok(())
    }
}

/// `Controlled` implementation for an actor mesh.
#[async_trait]
impl<A: Referable> Controlled for ActorMeshControlPlane<A> {
    type StateInner = ActorState;

    fn stall_counter() -> &'static Counter<u64> {
        &ACTOR_MESH_CONTROLLER_SUPERVISION_STALLS
    }

    fn id(&self) -> &ResourceId {
        self.actor_mesh
            .as_managed()
            .expect("actor mesh control plane requires a managed mesh")
            .id()
            .resource_id()
    }

    fn region(&self) -> &ndslice::Region {
        ndslice::view::Ranked::region(&self.actor_mesh)
    }

    fn subscribe_to_stream(
        &self,
        cx: &impl context::Actor,
        subscriber: hyperactor::PortRef<resource::RankedState<ActorState>>,
    ) -> anyhow::Result<()> {
        self.proc_mesh.agent_mesh().cast(
            cx,
            resource::StreamState::<ActorState> {
                id: self
                    .actor_mesh
                    .as_managed()
                    .expect("actor mesh control plane requires a managed mesh")
                    .id()
                    .resource_id()
                    .clone(),
                subscriber_rank: resource::Rank::default(),
                subscriber,
            },
        )?;
        Ok(())
    }

    fn forward_wait_rank_status(
        &self,
        cx: &impl context::Actor,
        msg: resource::WaitRankStatus,
    ) -> anyhow::Result<()> {
        self.proc_mesh.agent_mesh().cast(cx, msg)?;
        Ok(())
    }

    async fn poll_states(
        &self,
        cx: &impl context::Actor,
        supervision_display_name: &str,
        health_state: &mut HealthState,
    ) -> PollResult {
        let mesh_name = Controlled::id(self);

        // Actor-specific: first check if the proc mesh is dead before
        // trying to query their agents.
        let proc_states = self.proc_mesh.states(cx, None).await;
        if let Err(e) = proc_states {
            return send_poll_failure(
                cx,
                ActorSupervisionEvent::new(
                    cx.instance().self_addr().clone(),
                    None,
                    ActorStatus::generic_failure(format!(
                        "unable to query for proc states: {:?}",
                        e
                    )),
                    None,
                ),
                mesh_name,
                health_state,
            );
        }
        if let Some(proc_states) = proc_states.unwrap() {
            // Check if the proc mesh is still alive.
            if let Some((point, state)) = proc_states.iter().find(|(point, state)| {
                state.status.is_terminating()
                    && health_state
                        .statuses
                        .get(point)
                        .is_some_and(|(status, _)| !status.is_terminating())
            }) {
                // TODO: allow "actor supervision event" to be general, and
                // make the proc failure the cause. It is a hack to try to determine
                // the correct status based on process exit status.
                let actor_status = proc_state_to_actor_status(state);
                let stop_monitoring = actor_status.is_failed();
                let display = crate::actor_display_name(supervision_display_name, &point);
                let event = ActorSupervisionEvent::new(
                    // Attribute this to the monitored actor, even if the underlying
                    // cause is a proc_failure. We propagate the cause explicitly.
                    self.actor_mesh
                        .get(point.rank())
                        .unwrap()
                        .actor_addr()
                        .clone(),
                    Some(display),
                    actor_status,
                    None,
                );
                if stop_monitoring {
                    if health_state.mark_rank_terminating(
                        point.rank(),
                        resource::Status::Failed(event.to_string()),
                    ) {
                        send_state_change(cx, point.rank(), event, mesh_name, false, health_state);
                    }
                    return PollResult::StopMonitoring;
                } else {
                    health_state.mark_rank_terminating(point.rank(), resource::Status::Stopped);
                    send_state_change(cx, point.rank(), event, mesh_name, true, health_state);
                    return PollResult::Processed { did_notify: true };
                }
            }
        }

        // Query resource states with keepalive.
        let actor_states = self
            .proc_mesh
            .actor_states_with_keepalive(
                cx,
                self.actor_mesh
                    .as_managed()
                    .expect("actor mesh control plane requires a managed mesh")
                    .id()
                    .clone(),
                compute_keepalive(),
            )
            .await;
        match actor_states {
            Err(e) => send_poll_failure(
                cx,
                ActorSupervisionEvent::new(
                    cx.instance().self_addr().clone(),
                    Some(supervision_display_name.to_string()),
                    ActorStatus::generic_failure(format!(
                        "unable to query for actor states: {:?}",
                        e
                    )),
                    None,
                ),
                mesh_name,
                health_state,
            ),
            Ok(states) => {
                let did_notify =
                    health_state.apply_updates_and_notify(&states, |point, state, health_state| {
                        let expected_actor_id = self
                            .actor_mesh
                            .get(point.rank())
                            .map(|r| r.actor_addr().clone());
                        let events = actor_state_to_supervision_events(state, expected_actor_id);
                        if events.is_empty() {
                            return false;
                        }
                        // Notify at this update's current-view rank, not the
                        // payload's historical `create_rank`.
                        send_state_change(
                            cx,
                            point.rank(),
                            events[0].clone(),
                            mesh_name,
                            false,
                            health_state,
                        );
                        true
                    });
                PollResult::Processed { did_notify }
            }
        }
    }

    fn process_state(
        &self,
        cx: &impl context::Actor,
        state: resource::RankedState<ActorState>,
        health_state: &mut HealthState,
    ) -> bool {
        let resource::RankedState { rank, state } = state;
        let rank = rank.unwrap();
        let Ok(point) = Controlled::region(self).extent().point_of_rank(rank) else {
            return false;
        };
        // The controller's expected actor at this rank, used as the fallback
        // identity when the payload carries no `ActorState`.
        let expected_actor_id = self.actor_mesh.get(rank).map(|r| r.actor_addr().clone());
        let events = actor_state_to_supervision_events(state.clone(), expected_actor_id);

        let changed = health_state.maybe_update(point, state.status, state.generation);

        if changed && !events.is_empty() {
            send_state_change(
                cx,
                rank,
                events[0].clone(),
                Controlled::id(self),
                false,
                health_state,
            );
            true
        } else {
            false
        }
    }

    async fn handle_stop_request(
        &self,
        cx: &impl context::Actor,
        _supervision_display_name: &str,
        reason: String,
        health_state: &mut HealthState,
    ) -> anyhow::Result<()> {
        let mesh_name = Controlled::id(self);
        tracing::info!(
            actor_id = %cx.instance().self_addr(),
            actor_mesh = %mesh_name,
            "forwarding stop request from ActorMeshController to proc mesh"
        );

        // Let the client know that the controller has stopped. Since the monitor
        // is cancelled, it will not alert the owner or the subscribers.
        // We use a placeholder rank to get an actor id, but really there should
        // be a stop event for every rank in the mesh. Since every rank has the
        // same owner, we assume the rank doesn't matter, and the owner can just
        // assume the stop happened on all actors.
        let rank = 0usize;
        let event = ActorSupervisionEvent::new(
            self.actor_mesh
                .get(rank)
                .expect("mesh must have at least one rank")
                .actor_addr()
                .clone(),
            None,
            ActorStatus::Stopped("ActorMeshController received explicit stop request".to_string()),
            None,
        );
        let failure_message = MeshFailure {
            actor_mesh_name: Some(mesh_name.to_string()),
            event,
            crashed_ranks: vec![],
            // MFCA-1: controller-generated stop report.
            reporting_controller: Some(cx.instance().self_addr().id().clone()),
        };
        health_state.unhealthy_event = Some(Unhealthy::StreamClosed(failure_message.clone()));
        // We don't send a message to the owner on stops, because only the owner
        // can request a stop. We just send to subscribers instead, as they did
        // not request the stop themselves.
        for subscriber in health_state.subscribers.iter() {
            send_subscriber_message(cx, subscriber, failure_message.clone());
        }

        // max_rank and extent are only needed for the deprecated RankedValues.
        // TODO: add cmp::Ord to Point for a max() impl.
        let max_rank = health_state.statuses.keys().map(|p| p.rank()).max();
        let extent = health_state
            .statuses
            .keys()
            .next()
            .map(|p| p.extent().clone());

        // Cannot use "ActorMesh::stop" as it tries to message the controller.
        let actor_mesh_id = self
            .actor_mesh
            .as_managed()
            .expect("actor mesh control plane requires a managed mesh")
            .id();
        let result = async {
            self.proc_mesh
                .send_stop_actor_by_id(cx, actor_mesh_id, reason)?;
            self.proc_mesh
                .wait_actor_stopped_by_id(cx, actor_mesh_id)
                .await
        }
        .await;

        match result {
            Ok(statuses) => {
                // All stops successful, set actor status on health state.
                for (rank, status) in statuses.iter() {
                    health_state
                        .statuses
                        .entry(rank)
                        .and_modify(move |s| *s = (status, u64::MAX));
                }
            }
            Err(crate::Error::ActorStopError { statuses }) => {
                if let Some(max_rank) = max_rank {
                    let extent = extent.expect("no actors in mesh");
                    for (rank, status) in statuses.materialized_iter(max_rank).enumerate() {
                        *health_state
                            .statuses
                            .get_mut(&extent.point_of_rank(rank).expect("illegal rank"))
                            .unwrap() = (status.clone(), u64::MAX);
                    }
                }
            }
            Err(e) => {
                return Err(e.into());
            }
        }

        tracing::info!(
            actor_id = %cx.instance().self_addr(),
            actor_mesh = %mesh_name,
            "stopped mesh"
        );
        Ok(())
    }

    fn cleanup_stop(&self, cx: &impl context::Actor, reason: String) -> anyhow::Result<()> {
        let actor_mesh_id = self
            .actor_mesh
            .as_managed()
            .expect("actor mesh control plane requires a managed mesh")
            .id();
        self.proc_mesh
            .send_stop_actor_by_id(cx, actor_mesh_id, reason)?;
        Ok(())
    }
}

/// Controller for a proc mesh.
pub(crate) type ProcMeshController = ResourceController<ProcMeshRef>;

/// `Controlled` implementation for a proc mesh.
#[async_trait]
impl Controlled for ProcMeshRef {
    type StateInner = crate::host_mesh::host_agent::ProcState;

    fn stall_counter() -> &'static Counter<u64> {
        &PROC_MESH_CONTROLLER_SUPERVISION_STALLS
    }

    fn id(&self) -> &ResourceId {
        ProcMeshRef::id(self).resource_id()
    }

    fn region(&self) -> &ndslice::Region {
        ndslice::view::Ranked::region(self)
    }

    fn subscribe_to_stream(
        &self,
        cx: &impl context::Actor,
        subscriber: hyperactor::PortRef<resource::RankedState<Self::StateInner>>,
    ) -> anyhow::Result<()> {
        // A `ProcMeshController` is only ever created for host-backed proc
        // meshes (host_mesh.rs spawn path), so a host mesh should always be
        // present. Surface a violation as an error rather than panicking — this
        // runs from `init`, so a panic would abort the actor. Cast a single
        // StreamState to the host-agent mesh so each host streams its procs'
        // state back through the cast tree (fanning in at cast actor 0) instead
        // of every host dialing the subscriber directly.
        let host_mesh = self.hosts().ok_or_else(|| {
            anyhow::anyhow!(
                "ProcMeshController has no host mesh; it must run on a host-backed proc mesh"
            )
        })?;

        host_mesh.cast_stream_state(cx, ProcMeshRef::id(self).resource_id().clone(), subscriber)?;
        Ok(())
    }

    fn forward_wait_rank_status(
        &self,
        cx: &impl context::Actor,
        msg: resource::WaitRankStatus,
    ) -> anyhow::Result<()> {
        let hosts = self.hosts().ok_or_else(|| {
            anyhow::anyhow!("ProcMeshController cannot wait without a backing host mesh")
        })?;
        hosts.forward_wait_rank_status(cx, self.proc_ids(), Ranked::region(self).clone(), msg)
    }

    async fn poll_states(
        &self,
        cx: &impl context::Actor,
        supervision_display_name: &str,
        health_state: &mut HealthState,
    ) -> PollResult {
        let mesh_name = Controlled::id(self);

        match self.states(cx, compute_keepalive()).await {
            Err(e) => send_poll_failure(
                cx,
                ActorSupervisionEvent::new(
                    cx.instance().self_addr().clone(),
                    Some(supervision_display_name.to_string()),
                    ActorStatus::generic_failure(format!(
                        "unable to query for proc states: {:?}",
                        e
                    )),
                    None,
                ),
                mesh_name,
                health_state,
            ),
            Ok(None) => PollResult::Processed { did_notify: false },
            Ok(Some(states)) => {
                let did_notify = health_state.apply_updates_and_notify(
                    &states,
                    |_point, state, health_state| {
                        self.notify_proc_state_change(
                            cx,
                            supervision_display_name,
                            state,
                            health_state,
                        )
                    },
                );
                PollResult::Processed { did_notify }
            }
        }
    }

    fn process_state(
        &self,
        cx: &impl context::Actor,
        state: resource::RankedState<Self::StateInner>,
        health_state: &mut HealthState,
    ) -> bool {
        let resource::RankedState { rank, state } = state;
        let Ok(point) = Controlled::region(self)
            .extent()
            .point_of_rank(rank.unwrap())
        else {
            return false;
        };
        let changed = health_state.maybe_update(point, state.status.clone(), state.generation);
        if !changed {
            return false;
        }
        let display = Controlled::id(self).to_string();
        self.notify_proc_state_change(cx, &display, state, health_state)
    }

    async fn handle_stop_request(
        &self,
        cx: &impl context::Actor,
        _supervision_display_name: &str,
        reason: String,
        health_state: &mut HealthState,
    ) -> anyhow::Result<()> {
        let mesh_name = Controlled::id(self);
        tracing::info!(
            actor_id = %cx.instance().self_addr(),
            proc_mesh = %mesh_name,
            "ProcMeshController stopping proc mesh"
        );
        // Marker so subscribers know the mesh is being torn down on request.
        let event = ActorSupervisionEvent::new(
            cx.instance().self_addr().clone(),
            None,
            ActorStatus::Stopped("ProcMeshController received explicit stop request".to_string()),
            None,
        );
        let failure_message = MeshFailure {
            actor_mesh_name: Some(mesh_name.to_string()),
            event,
            crashed_ranks: vec![],
            // MFCA-1: controller-generated stop report.
            reporting_controller: Some(cx.instance().self_addr().id().clone()),
        };
        health_state.unhealthy_event = Some(Unhealthy::StreamClosed(failure_message.clone()));
        for subscriber in health_state.subscribers.iter() {
            send_subscriber_message(cx, subscriber, failure_message.clone());
        }

        let names = self.proc_ids().collect::<Vec<hyperactor::ProcAddr>>();
        let region = Ranked::region(self).clone();
        let Some(hosts) = self.hosts() else {
            return Ok(());
        };
        // wait_proc_mesh_stopped waits for every rank to reach a terminating
        // state before returning Ok, so we can apply its returned StatusMesh
        // verbatim. On error we still got per-rank statuses for whatever
        // ranks the host agents reported on; apply those too so health
        // state stays as accurate as we can make it.
        let max_rank = health_state.statuses.keys().map(|p| p.rank()).max();
        let extent = health_state
            .statuses
            .keys()
            .next()
            .map(|p| p.extent().clone());
        hosts.send_stop_proc_mesh(cx, names.iter().cloned(), &region, reason);
        match hosts
            .wait_proc_mesh_stopped(cx, self.id(), names, region)
            .await
        {
            Ok(statuses) => {
                for (rank, status) in statuses.iter() {
                    health_state
                        .statuses
                        .entry(rank)
                        .and_modify(move |s| *s = (status, u64::MAX));
                }
                Ok(())
            }
            Err(crate::Error::ProcMeshStopError { statuses }) => {
                if let (Some(max_rank), Some(extent)) = (max_rank, extent) {
                    for (rank, status) in statuses.materialized_iter(max_rank).enumerate() {
                        if let Ok(point) = extent.point_of_rank(rank) {
                            health_state
                                .statuses
                                .entry(point)
                                .and_modify(|s| *s = (status.clone(), u64::MAX));
                        }
                    }
                }
                Err(crate::Error::ProcMeshStopError { statuses }.into())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn cleanup_stop(&self, cx: &impl context::Actor, reason: String) -> anyhow::Result<()> {
        if let Some(hosts) = self.hosts() {
            hosts.send_stop_proc_mesh(cx, self.proc_ids(), Ranked::region(self), reason);
        }
        Ok(())
    }
}

impl ProcMeshRef {
    /// Translate a polled or streamed `State<ProcState>` into a supervision
    /// event on this proc-mesh controller. Returns `true` if a notification
    /// was sent (which suppresses the heartbeat path).
    fn notify_proc_state_change(
        &self,
        cx: &impl context::Actor,
        supervision_display_name: &str,
        state: resource::State<crate::host_mesh::host_agent::ProcState>,
        health_state: &mut HealthState,
    ) -> bool {
        let create_rank = state.state.as_ref().map(|s| s.create_rank);
        let actor_status = proc_state_to_actor_status(state);
        let event = ActorSupervisionEvent::new(
            cx.instance().self_addr().clone(),
            Some(supervision_display_name.to_string()),
            actor_status,
            None,
        );
        let rank = create_rank
            .and_then(|r| {
                ndslice::view::Ranked::region(self)
                    .extent()
                    .point_of_rank(r)
                    .ok()
            })
            .map(|p| p.rank())
            .unwrap_or(0);
        send_state_change(cx, rank, event, Controlled::id(self), true, health_state);
        true
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Deref;
    use std::time::Duration;
    use std::time::SystemTime;

    use hyperactor::Actor;
    use hyperactor::ActorRef;
    #[cfg(fbcode_build)]
    use hyperactor::Endpoint as _;
    use hyperactor::PortHandle;
    use hyperactor::actor::ActorErrorKind;
    use hyperactor::actor::ActorStatus;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::id::Label;
    use hyperactor::mailbox::DeliveryFailure;
    use hyperactor::mailbox::DeliveryFailureKind;
    use hyperactor::mailbox::InvalidReference;
    use hyperactor::mailbox::InvalidReferenceReason;
    use hyperactor::mailbox::MailboxSender;
    use hyperactor::mailbox::MessageEnvelope;
    use hyperactor::mailbox::PortGone;
    use hyperactor::mailbox::Undeliverable;
    use hyperactor::mailbox::UndeliverableReason;
    use hyperactor::supervision::ActorSupervisionEvent;
    use hyperactor_config::Flattrs;
    use ndslice::Extent;
    use ndslice::ViewExt;
    use ndslice::view::CollectMeshExt;
    use ndslice::view::Ranked;

    use super::ACTOR_MESH_SUBSCRIBER_MESSAGE;
    #[cfg(fbcode_build)]
    use super::ActorMeshControlPlane;
    #[cfg(fbcode_build)]
    use super::ActorMeshController;
    use super::HealthState;
    use super::PollResult;
    use super::ProcMeshController;
    use super::ResourceController;
    #[cfg(fbcode_build)]
    use super::SUPERVISION_POLL_FREQUENCY;
    use super::actor_state_to_supervision_events;
    use super::proc_state_to_actor_status;
    use super::proc_status_to_actor_status;
    use super::send_heartbeat;
    use super::send_poll_failure;
    use super::send_state_change;
    use crate::ActorMesh;
    use crate::ValueMesh;
    use crate::bootstrap::ProcStatus;
    use crate::casting::CAST_ACTOR_MESH_ID;
    #[cfg(fbcode_build)]
    use crate::host_mesh::GET_PROC_STATE_MAX_IDLE;
    #[cfg(fbcode_build)]
    use crate::host_mesh::PROC_SPAWN_MAX_IDLE;
    use crate::host_mesh::host_agent::ProcState;
    use crate::mesh_id::ActorMeshId;
    #[cfg(fbcode_build)]
    use crate::mesh_id::HostMeshId;
    use crate::mesh_id::ResourceId;
    use crate::proc_agent::ActorState;
    use crate::proc_agent::MESH_ORPHAN_TIMEOUT;
    #[cfg(fbcode_build)]
    use crate::proc_mesh::GET_ACTOR_STATE_MAX_IDLE;
    use crate::proc_mesh::USE_DIRECT_SPAWN;
    use crate::resource;
    use crate::supervision::MeshFailure;
    use crate::supervision::ProcFailure;
    use crate::supervision::typed_proc_failure;
    use crate::test_utils::local_host_mesh;
    use crate::testactor;
    use crate::testing;

    struct RoutingLoop;

    impl MailboxSender for RoutingLoop {
        fn post_unchecked(
            &self,
            envelope: MessageEnvelope,
            return_handle: PortHandle<Undeliverable<MessageEnvelope>>,
        ) {
            self.post(envelope, return_handle);
        }
    }

    #[tokio::test]
    async fn subscriber_ttl_expiry_drops_only_tagged_subscribers() {
        let instance = testing::instance();
        let mut host_mesh = local_host_mesh(1).await;
        let proc_mesh = host_mesh
            .spawn(instance, "subscriber_ttl", Extent::unity(), None, None)
            .await
            .unwrap();
        let statuses: ValueMesh<resource::Status> = std::iter::once(resource::Status::Running)
            .collect_mesh(proc_mesh.region().clone())
            .unwrap();
        let mut controller =
            ResourceController::new(proc_mesh.deref().clone(), None, None, statuses);
        let controller_instance = instance
            .proc()
            .actor_instance::<ProcMeshController>("subscriber_ttl_controller")
            .unwrap();
        let cx = &controller_instance.instance;
        let (subscriber_port, _subscriber_rx) = instance.open_port::<Option<MeshFailure>>();
        let subscriber = subscriber_port.bind();
        let (healthy_port, mut healthy_rx) = instance.open_port::<Option<MeshFailure>>();
        let healthy_subscriber = healthy_port.bind();
        controller
            .health_state
            .subscribers
            .insert(subscriber.clone());
        controller
            .health_state
            .subscribers
            .insert(healthy_subscriber.clone());

        for (tag, cast) in [
            (None, false),
            (Some(false), false),
            (None, true),
            (Some(true), false),
        ] {
            let mut headers = Flattrs::new();
            if let Some(tag) = tag {
                headers.set(ACTOR_MESH_SUBSCRIBER_MESSAGE, tag);
            }
            if cast {
                headers.set(
                    CAST_ACTOR_MESH_ID,
                    ActorMeshId::instance(Label::new("cast").unwrap()),
                );
            }
            let envelope = MessageEnvelope::serialize(
                cx.self_addr().clone(),
                subscriber.port_addr().clone(),
                &None::<MeshFailure>,
                headers.clone(),
            )
            .unwrap();
            let (return_handle, mut return_rx) =
                instance.open_port::<Undeliverable<MessageEnvelope>>();
            RoutingLoop.post(envelope, return_handle);
            let returned = tokio::time::timeout(Duration::from_secs(1), return_rx.recv())
                .await
                .expect("routing loop must return the expired heartbeat")
                .unwrap();
            assert!(matches!(
                returned.root_delivery_failure().unwrap().kind,
                DeliveryFailureKind::Expired(_),
            ));

            if tag == Some(true) {
                let mut failures = vec![returned.clone(), returned];
                for failure in [
                    DeliveryFailure::new(InvalidReference::new(
                        subscriber.port_addr().clone(),
                        InvalidReferenceReason::ActorNotExist,
                    )),
                    DeliveryFailure::new(UndeliverableReason::PortGone(PortGone::new(
                        subscriber.port_addr().clone(),
                        None,
                    ))),
                ] {
                    let mut envelope = MessageEnvelope::serialize(
                        cx.self_addr().clone(),
                        subscriber.port_addr().clone(),
                        &None::<MeshFailure>,
                        headers.clone(),
                    )
                    .unwrap();
                    envelope.push_delivery_failure(failure);
                    failures.push(Undeliverable::Returned(envelope));
                }
                for returned in failures {
                    controller
                        .health_state
                        .subscribers
                        .insert(subscriber.clone());
                    controller
                        .handle_delivery_failure_event(cx, returned.clone())
                        .await
                        .expect("a failed subscriber heartbeat must not fail the controller");
                    assert!(!controller.health_state.subscribers.contains(&subscriber));
                    controller
                        .handle_delivery_failure_event(cx, returned)
                        .await
                        .unwrap();
                }
            } else {
                let error = controller
                    .handle_delivery_failure_event(cx, returned)
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("ttl expired"));
                assert!(controller.health_state.subscribers.contains(&subscriber));
            }
            assert!(
                controller
                    .health_state
                    .subscribers
                    .contains(&healthy_subscriber)
            );
        }

        send_heartbeat(cx, &controller.health_state);
        assert_eq!(healthy_rx.recv().await.unwrap(), None);
        controller.cleanup(cx, None).await.unwrap();
        host_mesh.shutdown(instance).await.unwrap();
    }

    #[tokio::test]
    async fn controller_cleanup_notifies_subscribers_unless_stop_already_did() {
        let instance = testing::instance();
        let mut host_mesh = local_host_mesh(2).await;
        let proc_mesh = host_mesh
            .spawn(instance, "cleanup", Extent::unity(), None, None)
            .await
            .unwrap();
        let statuses: ValueMesh<resource::Status> =
            std::iter::repeat_n(resource::Status::Running, 2)
                .collect_mesh(proc_mesh.region().clone())
                .unwrap();
        let controller_instance = instance
            .proc()
            .actor_instance::<ProcMeshController>("cleanup_controller")
            .unwrap();
        let (owner, mut owner_rx) = instance.open_port::<MeshFailure>();

        for monitor in [None, Some(())] {
            let mut controller = ResourceController::new(
                proc_mesh.deref().clone(),
                None,
                Some(owner.bind()),
                statuses.clone(),
            );
            controller.monitor = monitor;
            controller
                .health_state
                .crashed_ranks
                .insert(0, failed_event(0, "rank 0 failed"));
            let (subscriber, mut subscriber_rx) = instance.open_port::<Option<MeshFailure>>();
            let (other_subscriber, mut other_rx) = instance.open_port::<Option<MeshFailure>>();
            controller
                .health_state
                .subscribers
                .insert(subscriber.bind());
            controller
                .health_state
                .subscribers
                .insert(other_subscriber.bind());

            controller
                .cleanup(&controller_instance.instance, None)
                .await
                .unwrap();

            for receiver in [&mut subscriber_rx, &mut other_rx] {
                let failure = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
                    .await
                    .expect("controller cleanup must notify every subscriber")
                    .unwrap()
                    .unwrap();
                assert!(failure.crashed_ranks.is_empty());
                assert_eq!(failure.actor_mesh_name, Some(proc_mesh.id().to_string()));
                assert_eq!(
                    failure.event.actor_status,
                    ActorStatus::Stopped("resource controller stopped".to_string())
                );
                assert_eq!(
                    failure.reporting_controller,
                    Some(controller_instance.instance.self_addr().id().clone())
                );
            }
            assert_eq!(owner_rx.try_recv().unwrap(), None);
        }

        let mut controller = ResourceController::new(
            proc_mesh.deref().clone(),
            None,
            Some(owner.bind()),
            statuses.clone(),
        );
        controller.stop_notified = true;
        let (subscriber, mut subscriber_rx) = instance.open_port::<Option<MeshFailure>>();
        controller
            .health_state
            .subscribers
            .insert(subscriber.bind());
        controller
            .cleanup(&controller_instance.instance, None)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), subscriber_rx.recv())
                .await
                .is_err(),
            "cleanup after an explicit stop must not notify subscribers again"
        );
        host_mesh.shutdown(instance).await.unwrap();
    }

    #[tokio::test]
    async fn poll_failure_consumes_one_terminal_rank_for_owner_notification_bound() {
        let instance = testing::instance();
        let (owner_port, mut owner_rx) = instance.open_port::<MeshFailure>();
        let mesh_name = ResourceId::instance(Label::new("workers").unwrap());
        let region: ndslice::Region = ndslice::extent!(gpus = 3).into();
        let statuses = (0..3)
            .map(|rank| {
                (
                    region.extent().point_of_rank(rank).unwrap(),
                    resource::Status::Running,
                )
            })
            .collect();
        let mut health_state = HealthState::new(statuses, Some(owner_port.bind()));

        let rank0_event = failed_event(0, "rank 0 failed");
        assert!(
            health_state
                .mark_rank_terminating(0, resource::Status::Failed("rank 0 failed".to_string()))
        );
        send_state_change(
            &instance,
            0,
            rank0_event.clone(),
            &mesh_name,
            false,
            &mut health_state,
        );
        let rank0_failure = owner_rx.recv().await.unwrap();
        assert_eq!(rank0_failure.crashed_ranks, vec![0]);
        assert_eq!(rank0_failure.event, rank0_event);

        let poll_event = failed_event(99, "unable to query for actor states");
        assert!(matches!(
            send_poll_failure(&instance, poll_event.clone(), &mesh_name, &mut health_state),
            PollResult::StopMonitoring
        ));
        let poll_failure = owner_rx.recv().await.unwrap();
        assert_eq!(poll_failure.crashed_ranks, vec![1]);
        assert_eq!(poll_failure.event, poll_event);

        let late_rank1_event = failed_event(1, "late rank 1 failure");
        if health_state.mark_rank_terminating(
            1,
            resource::Status::Failed("late rank 1 failure".to_string()),
        ) {
            send_state_change(
                &instance,
                1,
                late_rank1_event,
                &mesh_name,
                false,
                &mut health_state,
            );
        }
        assert_eq!(owner_rx.try_recv().unwrap(), None);

        let rank2_event = failed_event(2, "rank 2 failed");
        assert!(
            health_state
                .mark_rank_terminating(2, resource::Status::Failed("rank 2 failed".to_string()))
        );
        send_state_change(
            &instance,
            2,
            rank2_event.clone(),
            &mesh_name,
            false,
            &mut health_state,
        );
        let rank2_failure = owner_rx.recv().await.unwrap();
        assert_eq!(rank2_failure.crashed_ranks, vec![2]);
        assert_eq!(rank2_failure.event, rank2_event);

        assert_eq!(health_state.first_non_terminating_rank(), None);
        assert_eq!(owner_rx.try_recv().unwrap(), None);
    }

    // MFCA-1/MFCA-3: `send_state_change` stamps the reporting controller's id on
    // the owner post (and the subscriber copy) even when the event subject is a
    // ProcAgent rather than the controller or a mesh member.
    #[tokio::test]
    async fn owner_post_carries_reporting_controller_with_procagent_subject() {
        let instance = testing::instance();
        let (owner_port, mut owner_rx) = instance.open_port::<MeshFailure>();
        let (sub_port, mut sub_rx) = instance.open_port::<Option<MeshFailure>>();
        let mesh_name = ResourceId::instance(Label::new("workers").unwrap());
        let region: ndslice::Region = ndslice::extent!(gpus = 1).into();
        let statuses = std::iter::once((
            region.extent().point_of_rank(0).unwrap(),
            resource::Status::Running,
        ))
        .collect();
        let mut health_state = HealthState::new(statuses, Some(owner_port.bind()));
        health_state.subscribers.insert(sub_port.bind());

        // Event subject is a ProcAgent, distinct from the controller (the
        // synthesized-timeout shape that defeats event-subject inference).
        let procagent = ResourceId::proc_addr_from_name(ChannelAddr::Local(0), "agent_proc")
            .actor_addr("proc_agent");
        let event = ActorSupervisionEvent::new(
            procagent.clone(),
            None,
            ActorStatus::Failed(ActorErrorKind::Generic(
                "unable to query for actor states".to_string(),
            )),
            None,
        );
        assert!(
            health_state.mark_rank_terminating(0, resource::Status::Failed("boom".to_string()))
        );
        send_state_change(&instance, 0, event, &mesh_name, false, &mut health_state);

        let controller_id = instance.self_addr().id().clone();
        let owner_failure = owner_rx.recv().await.unwrap();
        // MFCA-1: the owner post carries the controller id.
        assert_eq!(
            owner_failure.reporting_controller,
            Some(controller_id.clone())
        );
        // MFCA-3: the event subject stays the ProcAgent, distinct from the reporter.
        assert_eq!(owner_failure.event.actor_id, procagent);
        assert_ne!(owner_failure.event.actor_id.id(), &controller_id);

        // The subscriber copy carries the same reporter after the clone.
        let sub_failure = sub_rx
            .recv()
            .await
            .unwrap()
            .expect("subscriber failure is Some");
        assert_eq!(sub_failure.reporting_controller, Some(controller_id));
    }

    fn failed_event(rank: usize, message: &str) -> ActorSupervisionEvent {
        ActorSupervisionEvent::new(
            ResourceId::proc_addr_from_name(ChannelAddr::Local(0), "test_proc")
                .actor_addr(format!("worker_{rank}")),
            None,
            ActorStatus::Failed(ActorErrorKind::Generic(message.to_string())),
            None,
        )
    }

    #[test]
    fn polled_actor_state_uses_current_view_point() {
        let region: ndslice::Region = ndslice::extent!(gpus = 1).into();
        let point = region.extent().point_of_rank(0).unwrap();
        let actor_id = failed_event(0, "actor id").actor_id;
        let states = vec![resource::State {
            id: ResourceId::instance(Label::new("worker").unwrap()),
            status: resource::Status::Running,
            state: Some(ActorState {
                actor_id,
                create_rank: 9,
                supervision_events: vec![],
            }),
            generation: 1,
            timestamp: std::time::SystemTime::now(),
        }]
        .into_iter()
        .collect_mesh::<crate::ValueMesh<_>>(region.clone())
        .unwrap();
        let mut health_state = HealthState::new(
            vec![(point, resource::Status::Initializing)]
                .into_iter()
                .collect(),
            None,
        );
        let mut observed_rank = None;

        health_state.apply_updates_and_notify(&states, |point, state, _| {
            observed_rank = Some(point.rank());
            assert_eq!(state.state.unwrap().create_rank, 9);
            true
        });

        assert_eq!(observed_rank, Some(0));
    }

    #[test]
    fn failed_actor_state_without_payload_uses_expected_actor() {
        let actor_id = failed_event(4, "actor id").actor_id;
        let state = resource::State {
            id: ResourceId::instance(Label::new("worker").unwrap()),
            status: resource::Status::Failed("spawn failed".to_string()),
            state: None,
            generation: 1,
            timestamp: std::time::SystemTime::now(),
        };

        let events = actor_state_to_supervision_events(state, Some(actor_id.clone()));

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].actor_id, actor_id);
        assert!(matches!(events[0].actor_status, ActorStatus::Failed(_)));
    }

    /// Wraps a host mesh's shutdown guard and the spawned host child
    /// processes so tests can simulate an unclean host crash by killing
    /// the children directly rather than asking an in-mesh actor to
    /// `process::exit`, which can also tear down the test binary.
    #[cfg(fbcode_build)]
    struct TestHostMesh {
        guard: crate::host_mesh::HostMeshShutdownGuard,
        children: Vec<tokio::process::Child>,
    }

    #[cfg(fbcode_build)]
    impl TestHostMesh {
        async fn kill_hosts(&mut self) {
            for child in &mut self.children {
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
            self.children.clear();
        }
    }

    #[cfg(fbcode_build)]
    impl std::ops::Deref for TestHostMesh {
        type Target = crate::host_mesh::HostMeshShutdownGuard;

        fn deref(&self) -> &Self::Target {
            &self.guard
        }
    }

    #[cfg(fbcode_build)]
    impl std::ops::DerefMut for TestHostMesh {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.guard
        }
    }

    /// Verify that actors spawned without a controller are cleaned up
    /// when their keepalive expiry lapses. We:
    ///   1. Enable the orphan timeout on the `ProcMeshAgent`.
    ///   2. Spawn actors as *system actors* (no `ActorMeshController`).
    ///   3. Send a single keepalive with a short expiry time.
    ///   4. Wait for the expiry to pass and `SelfCheck` to fire.
    ///   5. Assert that the actors are now stopped.
    #[tokio::test]
    async fn test_orphaned_actors_are_cleaned_up() {
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, false);
        // Short orphan timeout so SelfCheck fires frequently.
        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, Some(Duration::from_secs(1)));

        let instance = testing::instance();
        let host_mesh = local_host_mesh(2).await;
        let proc_mesh = host_mesh
            .spawn(instance, "test", Extent::unity(), None, None)
            .await
            .unwrap();

        let actor_name = ActorMeshId::instance(Label::new("orphan_test").unwrap());
        // Spawn as a system actor so no controller is created. This lets us
        // control keepalive messages directly without the controller
        // interfering.
        let actor_mesh: ActorMesh<testactor::TestActor> = proc_mesh
            .spawn_with_name(instance, actor_name.clone(), &(), None, true)
            .await
            .unwrap();
        assert!(
            actor_mesh.deref().extent().num_ranks() > 0,
            "should have spawned at least one actor"
        );

        // Send a keepalive with a short expiry. This is what the
        // ActorMeshController would normally do on each supervision poll.
        let states = proc_mesh
            .actor_states_with_keepalive(
                instance,
                actor_name.clone(),
                Some(std::time::SystemTime::now() + Duration::from_secs(2)),
            )
            .await
            .unwrap();
        // All actors should be running right now.
        for state in states.values() {
            assert_eq!(
                state.status,
                resource::Status::Running,
                "actor should be running before expiry"
            );
        }

        // Poll until all actors are stopped, rather than sleeping a
        // fixed duration. The expiry is 2s and SelfCheck fires every 1s,
        // so this should converge quickly, but we allow a generous timeout
        // for slow CI environments.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let states = proc_mesh
                .actor_states(instance, actor_name.clone())
                .await
                .unwrap();
            if states
                .values()
                .all(|s| s.status == resource::Status::Stopped)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for actors to be stopped after keepalive expiry"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Create a multi-process host mesh that propagates the current
    /// process's config overrides to child processes via Bootstrap.
    #[cfg(fbcode_build)]
    async fn host_mesh_with_config(n: usize) -> TestHostMesh {
        use hyperactor::channel::ChannelTransport;
        use tokio::process::Command;

        let program = crate::testresource::get("monarch/hyperactor_mesh/bootstrap");
        let mut host_addrs = vec![];
        let mut children = Vec::new();
        let mut ready = Vec::new();
        for _ in 0..n {
            host_addrs.push(hyperactor::ProcAddr::instance(
                ChannelTransport::Unix.any(),
                "service",
            ));
        }

        for host in host_addrs.iter() {
            let callback = crate::bootstrap::HostBootstrapReady::new(host.addr().clone()).unwrap();
            let mut cmd = Command::new(program.clone());
            let boot = crate::Bootstrap::Host {
                addr: host.clone(),
                callback_addr: callback.callback_addr(),
                command: None,
                config: Some(hyperactor_config::global::attrs()),
                exit_on_shutdown: false,
            };
            boot.to_env(&mut cmd);
            cmd.kill_on_drop(false);
            // SAFETY: pre_exec sets PR_SET_PDEATHSIG so the child is
            // cleaned up if the parent (test) process dies.
            unsafe {
                cmd.pre_exec(crate::bootstrap::install_pdeathsig_kill);
            }
            children.push(cmd.spawn().unwrap());
            ready.push(callback);
        }
        for callback in ready {
            callback.wait().await.unwrap();
        }

        let host_mesh = crate::HostMeshRef::from_hosts(
            HostMeshId::instance(Label::new("test").unwrap()),
            host_addrs,
        );
        TestHostMesh {
            guard: crate::host_mesh::HostMesh::take(host_mesh).shutdown_guard(),
            children,
        }
    }

    /// Verify that actors are cleaned up via the orphan timeout when the
    /// `ActorMeshController`'s host process crashes. Unlike the system-actor
    /// test above, this spawns actors through a real controller (via
    /// `WrapperActor`) and then kills the controller's host process
    /// uncleanly. The agents on the surviving proc mesh detect the expired
    /// keepalive and stop the actors.
    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_orphaned_actors_cleaned_up_on_controller_crash() {
        assert_orphaned_actors_cleaned_up_on_owner_crash(false).await;
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_data_mesh_orphaned_actors_cleaned_up_on_owner_crash() {
        assert_orphaned_actors_cleaned_up_on_owner_crash(true).await;
    }

    #[cfg(fbcode_build)]
    async fn assert_orphaned_actors_cleaned_up_on_owner_crash(use_direct_spawn: bool) {
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, use_direct_spawn);
        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, Some(Duration::from_secs(2)));
        let _poll = config.override_key(SUPERVISION_POLL_FREQUENCY, Duration::from_secs(1));
        let _proc_spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));
        let _host_spawn = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_secs(60),
        );

        let instance = testing::instance();
        let num_replicas = 1;

        // Host mesh for the test actors (these survive the crash).
        // host_mesh_with_config propagates config overrides to child
        // processes via Bootstrap, so agents boot with
        // MESH_ORPHAN_TIMEOUT=2s and start the SelfCheck loop.
        let mut actor_hm = host_mesh_with_config(num_replicas).await;
        let actor_proc_mesh = actor_hm
            .spawn(instance, "actors", Extent::unity(), None, None)
            .await
            .unwrap();

        // Host mesh for the wrapper + controller (will be killed).
        let mut controller_hm = host_mesh_with_config(1).await;
        let controller_proc_mesh = controller_hm
            .spawn(instance, "controller", Extent::unity(), None, None)
            .await
            .unwrap();

        let child_name = ActorMeshId::instance(Label::new("orphan_child").unwrap());

        let (supervision_port, _supervision_receiver) =
            instance.open_port::<ActorSupervisionEvent>();
        let supervisor = supervision_port.bind();

        let _wrapper_mesh: ActorMesh<testactor::WrapperActor> = controller_proc_mesh
            .spawn(
                instance,
                "wrapper",
                &(
                    actor_proc_mesh.deref().clone(),
                    supervisor,
                    child_name.clone(),
                ),
            )
            .await
            .unwrap();

        // Arm managed keepalives or establish the remote supervision link.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let child_ref = crate::ActorMeshRef::<testactor::TestActor>::try_new_data(
            child_name.clone(),
            actor_proc_mesh.region().clone(),
            actor_proc_mesh
                .proc_ids()
                .map(|proc| {
                    hyperactor::ActorRef::attest(proc.actor_addr_uid(child_name.uid().clone()))
                })
                .collect(),
        )
        .unwrap();
        testactor::assert_casting_correctness(&child_ref, instance, None).await;
        let monitor = child_ref.monitor(instance);

        // Kill the controller's host process uncleanly. The TestActors on
        // actor_proc_mesh survive. Killing the host (rather than asking the
        // wrapper actor to `process::exit`) is critical: the wrapper runs
        // in this same test binary's address space when the host mesh is
        // co-located, so an in-process exit would also tear down the test
        // runner.
        controller_hm.kill_hosts().await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let stopped = if use_direct_spawn {
                (0..num_replicas).all(|rank| {
                    monitor
                        .status(rank)
                        .is_some_and(|status| status.is_terminal())
                })
            } else {
                actor_proc_mesh
                    .actor_states(instance, child_name.clone())
                    .await
                    .unwrap()
                    .values()
                    .all(|state| state.status == resource::Status::Stopped)
            };
            if stopped {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for actors to be stopped after controller crash and orphan timeout"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        let _ = actor_hm.shutdown(instance).await;
    }

    #[test]
    fn test_proc_status_to_actor_status_stopped_cleanly() {
        let status = proc_status_to_actor_status(Some(ProcStatus::Stopped {
            exit_code: 0,
            stderr_tail: vec![],
        }));
        assert!(
            matches!(status, ActorStatus::Stopped(ref msg) if msg.contains("cleanly")),
            "expected Stopped, got {:?}",
            status
        );
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_actor_owner_notified_on_host_crash() {
        assert_host_exit_supervision(true).await;
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_actor_owner_not_notified_on_host_shutdown() {
        assert_host_exit_supervision(false).await;
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_stopped_rank_does_not_hide_active_rank_host_loss() {
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, false);
        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, None);
        let _idle = config.override_key(GET_PROC_STATE_MAX_IDLE, Duration::from_secs(1));
        let _actor_idle = config.override_key(GET_ACTOR_STATE_MAX_IDLE, Duration::from_secs(1));
        let _spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));

        let instance = testing::instance();
        let mut hosts = host_mesh_with_config(2).await;
        let procs = hosts
            .spawn(instance, "workers", Extent::unity(), None, None)
            .await
            .unwrap();
        let child_name = ActorMeshId::instance(Label::new("stopped_and_active").unwrap());
        let child = procs
            .spawn_with_name::<testactor::TestActor, _>(
                instance,
                child_name.clone(),
                &(),
                None,
                true,
            )
            .await
            .unwrap();
        let (owner, mut owner_rx) = instance.open_port::<MeshFailure>();
        let mut controller: ActorMeshController<testactor::TestActor> = ResourceController::new(
            ActorMeshControlPlane::new(child.deref().clone(), procs.deref().clone()),
            None,
            Some(owner.bind()),
            crate::StatusMesh::from_single(child.region().clone(), resource::Status::Running),
        );
        let controller_instance = instance
            .proc()
            .actor_instance::<ActorMeshController<testactor::TestActor>>("manual_poll_controller")
            .unwrap();
        let cx = &controller_instance.instance;
        child.get(0).unwrap().post(
            instance,
            testactor::CauseSupervisionEvent {
                kind: testactor::SupervisionEventType::ProcessExit(0),
                send_to_children: false,
            },
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let states = procs.states(instance, None).await.unwrap().unwrap();
                if states.get(0).unwrap().status == resource::Status::Stopped {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("rank 0 must exit cleanly while its host remains reachable");

        let display = child_name.to_string();
        let result = super::Controlled::poll_states(
            &controller.mesh,
            cx,
            &display,
            &mut controller.health_state,
        )
        .await;
        assert!(matches!(result, PollResult::Processed { did_notify: true }));
        assert!(!controller.health_state.all_terminating());
        assert_eq!(owner_rx.try_recv().unwrap(), None);

        hosts.children[0].start_kill().unwrap();
        hosts.children[0].wait().await.unwrap();
        let result = super::Controlled::poll_states(
            &controller.mesh,
            cx,
            &display,
            &mut controller.health_state,
        )
        .await;
        assert!(matches!(
            result,
            PollResult::Processed { did_notify: false }
        ));
        assert!(!controller.health_state.all_terminating());
        assert_eq!(owner_rx.try_recv().unwrap(), None);

        hosts.children[1].start_kill().unwrap();
        hosts.children[1].wait().await.unwrap();
        let result = super::Controlled::poll_states(
            &controller.mesh,
            cx,
            &display,
            &mut controller.health_state,
        )
        .await;
        assert!(matches!(result, PollResult::StopMonitoring));
        let failure = owner_rx.recv().await.unwrap();
        assert_eq!(failure.actor_mesh_name, Some(display));
        assert_eq!(failure.crashed_ranks, vec![1]);
        assert_eq!(failure.event.actor_id, *child.get(1).unwrap().actor_addr());
        assert!(failure.event.is_error());
    }

    #[cfg(fbcode_build)]
    async fn assert_host_exit_supervision(crash: bool) {
        let config = hyperactor_config::global::lock();
        let _mode = config.override_key(USE_DIRECT_SPAWN, false);
        let _orphan = config.override_key(MESH_ORPHAN_TIMEOUT, None);
        let _poll = config.override_key(SUPERVISION_POLL_FREQUENCY, Duration::from_secs(1));
        let _idle = config.override_key(GET_PROC_STATE_MAX_IDLE, Duration::from_secs(1));
        let _actor_idle = config.override_key(GET_ACTOR_STATE_MAX_IDLE, Duration::from_secs(1));
        let _spawn = config.override_key(PROC_SPAWN_MAX_IDLE, Duration::from_secs(60));

        let instance = testing::instance();
        let mut worker_hosts = host_mesh_with_config(1).await;
        let workers = worker_hosts
            .spawn(instance, "workers", Extent::unity(), None, None)
            .await
            .unwrap();
        let child_name = ActorMeshId::instance(Label::new("host_crash_child").unwrap());
        let (supervision_port, mut supervision_rx) = instance.open_port::<MeshFailure>();
        let child = workers
            .spawn_with_name::<testactor::TestActor, _>(
                instance,
                child_name.clone(),
                &(),
                None,
                true,
            )
            .await
            .unwrap();
        let controller: ActorMeshController<testactor::TestActor> = ResourceController::new(
            ActorMeshControlPlane::new(child.deref().clone(), workers.deref().clone()),
            None,
            Some(supervision_port.bind()),
            crate::StatusMesh::from_single(child.region().clone(), resource::Status::Running),
        );
        let controller = instance.spawn_with_label("host_exit_controller", controller);

        if crash {
            worker_hosts.kill_hosts().await;
        } else {
            worker_hosts.shutdown(instance).await.unwrap();
            worker_hosts.kill_hosts().await;
        }

        let timeout = Duration::from_secs(if crash { 10 } else { 3 });
        let failure = tokio::time::timeout(timeout, supervision_rx.recv()).await;
        controller.stop("test complete").unwrap();
        if !crash {
            assert!(
                failure.is_err(),
                "host shutdown must not notify the owner: {failure:?}"
            );
            return;
        }
        let failure = failure
            .expect("host loss must reach the owner without calls to the child")
            .unwrap();
        assert_eq!(failure.actor_mesh_name, Some(child_name.to_string()));
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert!(failure.event.is_error());
        assert!(
            failure.event.to_string().contains("host unreachable"),
            "{failure:?}"
        );
    }

    #[test]
    fn test_missing_proc_state_preserves_resource_status() {
        for (status, is_error) in [
            (resource::Status::Timeout(Duration::from_secs(1)), true),
            (resource::Status::Failed("spawn failed".to_string()), true),
            (resource::Status::Stopping, false),
            (resource::Status::Stopped, false),
            (resource::Status::NotExist, false),
        ] {
            let actor_status = proc_state_to_actor_status(resource::State {
                id: ResourceId::instance(Label::new("proc").unwrap()),
                status,
                state: None,
                generation: 0,
                timestamp: std::time::SystemTime::now(),
            });
            assert_eq!(actor_status.is_failed(), is_error, "{actor_status:?}");
        }
    }

    fn proc_state_with_status(
        status: resource::Status,
        proc_status: ProcStatus,
    ) -> resource::State<ProcState> {
        let proc_id = ResourceId::proc_addr_from_name(ChannelAddr::Local(0), "proc");
        resource::State {
            id: ResourceId::new(proc_id.uid().clone(), proc_id.label().cloned()),
            status,
            state: Some(ProcState {
                mesh_agent: ActorRef::attest(proc_id.actor_addr("proc_agent")),
                proc_id,
                create_rank: 0,
                bootstrap_command: None,
                proc_status: Some(proc_status),
            }),
            generation: 0,
            timestamp: SystemTime::now(),
        }
    }

    #[test]
    fn test_status_timeout_is_typed_unreachable() {
        let status = proc_state_to_actor_status(proc_state_with_status(
            resource::Status::Timeout(Duration::from_secs(1)),
            ProcStatus::Stopping {
                started_at: SystemTime::now(),
            },
        ));
        assert_eq!(
            typed_proc_failure(&status),
            (
                "host unreachable: no status received from process within 1s",
                ProcFailure::Unreachable {
                    timeout: Duration::from_secs(1),
                },
            )
        );
    }

    #[test]
    fn test_resource_failure_overrides_stale_proc_stop() {
        for status in [
            resource::Status::Timeout(Duration::from_secs(1)),
            resource::Status::Failed("host unavailable".to_string()),
        ] {
            for proc_status in [
                ProcStatus::Stopped {
                    exit_code: 0,
                    stderr_tail: vec![],
                },
                ProcStatus::Stopping {
                    started_at: SystemTime::now(),
                },
            ] {
                let actor_status = proc_state_to_actor_status(proc_state_with_status(
                    status.clone(),
                    proc_status.clone(),
                ));
                assert!(
                    actor_status.is_failed(),
                    "{status:?} with {proc_status:?}: {actor_status:?}"
                );
            }
        }
    }

    #[test]
    fn test_resource_failure_preserves_known_proc_failure() {
        let status = proc_state_to_actor_status(proc_state_with_status(
            resource::Status::Failed("Killed(sig=9)".to_string()),
            ProcStatus::Killed {
                signal: 9,
                core_dumped: false,
                stderr_tail: vec![],
            },
        ));
        assert_eq!(
            typed_proc_failure(&status),
            (
                "the process this actor was running on failed: Killed(sig=9)",
                ProcFailure::Killed {
                    signal: 9,
                    core_dumped: false,
                    stderr_tail: vec![],
                },
            )
        );
    }

    #[test]
    fn test_proc_status_to_actor_status_nonzero_exit() {
        let status = proc_status_to_actor_status(Some(ProcStatus::Stopped {
            exit_code: 1,
            stderr_tail: vec![],
        }));
        assert!(
            matches!(status, ActorStatus::Failed(_)),
            "expected Failed, got {:?}",
            status
        );
    }

    #[test]
    fn test_proc_failure_includes_stderr_tail() {
        let tail = vec![
            "first diagnostic".to_string(),
            "last diagnostic".to_string(),
        ];
        for (status, prefix, failure) in [
            (
                ProcStatus::Stopped {
                    exit_code: 70,
                    stderr_tail: tail.clone(),
                },
                "the process this actor was running on exited with non-zero code 70",
                ProcFailure::Exited {
                    code: 70,
                    stderr_tail: tail.clone(),
                },
            ),
            (
                ProcStatus::Killed {
                    signal: 6,
                    core_dumped: true,
                    stderr_tail: tail.clone(),
                },
                "the process this actor was running on failed: Killed(sig=6, core)",
                ProcFailure::Killed {
                    signal: 6,
                    core_dumped: true,
                    stderr_tail: tail.clone(),
                },
            ),
        ] {
            let status = proc_status_to_actor_status(Some(status));
            assert_eq!(
                typed_proc_failure(&status),
                (
                    format!("{prefix}\nstderr tail:\nfirst diagnostic\nlast diagnostic").as_str(),
                    failure,
                ),
            );
        }
        assert_eq!(
            proc_status_to_actor_status(Some(ProcStatus::Stopped {
                exit_code: 0,
                stderr_tail: vec!["normal shutdown output".to_string()],
            })),
            ActorStatus::Stopped("process exited cleanly".to_string()),
        );
    }

    #[test]
    fn test_proc_status_to_actor_status_stopping_is_not_a_failure() {
        let status = proc_status_to_actor_status(Some(ProcStatus::Stopping {
            started_at: std::time::SystemTime::now(),
        }));
        assert!(
            matches!(status, ActorStatus::Stopped(ref msg) if msg.contains("stopping")),
            "expected Stopped, got {:?}",
            status
        );
    }

    #[test]
    fn test_proc_status_to_actor_status_none() {
        let status = proc_status_to_actor_status(None);
        assert!(
            matches!(status, ActorStatus::Stopped(_)),
            "expected Stopped, got {:?}",
            status
        );
    }

    #[test]
    fn test_proc_status_to_actor_status_killed() {
        let status = proc_status_to_actor_status(Some(ProcStatus::Killed {
            signal: 9,
            core_dumped: false,
            stderr_tail: vec![],
        }));
        assert!(
            matches!(status, ActorStatus::Failed(_)),
            "expected Failed, got {:?}",
            status
        );
    }

    #[test]
    fn test_proc_status_to_actor_status_failed() {
        let status = proc_status_to_actor_status(Some(ProcStatus::Failed {
            reason: "oom".to_string(),
        }));
        assert!(
            matches!(status, ActorStatus::Failed(_)),
            "expected Failed, got {:?}",
            status
        );
    }

    /// Force the supervision loop to look stalled by handing `check_stall` an
    /// `expected_time` several poll intervals in the past, then assert it both
    /// logs the warning and records the stall duration. This is the cheapest
    /// way to eyeball the warning the controller emits in production without
    /// standing up a real mesh.
    #[tracing_test::traced_test]
    #[test]
    fn test_check_stall_logs_when_late() {
        use std::time::SystemTime;

        use hyperactor::id::ActorId;
        use hyperactor::id::ProcId;

        let poll = hyperactor_config::global::get(super::SUPERVISION_POLL_FREQUENCY);
        // Pretend the CheckState handler was due five poll intervals ago.
        let expected_time = SystemTime::now() - poll * 5;

        let proc = ProcId::instance(Label::new("stall_demo").unwrap());
        let actor_id = ActorId::singleton(Label::new("controller").unwrap(), proc);

        super::check_stall(
            expected_time,
            &actor_id,
            &super::ACTOR_MESH_CONTROLLER_SUPERVISION_STALLS,
        );

        // The reported lateness is `now - expected_time` (~5 poll intervals),
        // which humantime renders at full precision (e.g. "50s 343us 134ns").
        // Assert only on the stable prefix so the test stays deterministic.
        assert!(
            logs_contain("Handler<CheckState> is stalled by"),
            "expected a stall warning to be logged"
        );
    }
}
