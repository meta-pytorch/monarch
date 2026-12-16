/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Multicast liveness monitoring.
//!
//! [`MeshMonitor`] shares one monitor actor across a mesh and its views.
//! Tagged terminal notifications update their ranks directly. Periodic polls
//! cast [`StatusMessage::GetStatusOverlay`]; the tree merges the replies by
//! rank. The monitor checks unresolved ranks with bounded direct requests.
//!
//! The design, its invariants (MM-*), and its costs are specified in the
//! hyperactor-mesh book, "Mesh Monitoring"
//! (`docs/source/books/hyperactor-mesh-book/src/meshes/mesh-monitoring.md`).
//!
//! - **MM-1 (final failures):** the first failure recorded for a rank is final.
//! - **MM-2 (notifications):** terminal notifications apply while dormant.
//! - **MM-3 (polling while active):** only active views' ranks are polled.
//! - **MM-4 (one round):** one poll round at a time, off the actor's handlers.
//! - **MM-5 (prompt application):** poll results apply as their replies arrive.
//! - **MM-6 (coverage):** every polled member gets a status each round.
//! - **MM-7 (rank order):** each view reports failures in its own rank order.
//! - **MM-8 (sharing):** one monitor actor per mesh per calling actor.
//! - **MM-9 (detection bound):** an unreachable member fails within one poll
//!   delay, the cast latency, the cast idle timeout, and the request timeout.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::future::IntoFuture;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream;
use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::ActorHandle;
use hyperactor::ActorRef;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor::RemoteHandles;
use hyperactor::RemoteMessage;
use hyperactor::StatusMessage;
use hyperactor::TerminalStatus;
use hyperactor::actor::ActorErrorKind;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::ActorStoppingReason;
use hyperactor::actor::Referable;
use hyperactor::actor_local::ActorLocal;
use hyperactor::config::ACTOR_MONITOR_POLL_INTERVAL;
use hyperactor::config::ACTOR_MONITOR_REQUEST_TIMEOUT;
use hyperactor::context;
use hyperactor::mailbox::Message;
use hyperactor::mailbox::MessageEnvelope;
use hyperactor::mailbox::PortReceiver;
use hyperactor::mailbox::Undeliverable;
use hyperactor::mailbox::UndeliverableReason;
use hyperactor::monitor::DEFAULT_INITIAL_DELAY;
use hyperactor::monitor::MonitorFailure;
use hyperactor::monitor::MonitorStatus;
use hyperactor::monitor::SyntheticSupervision;
use hyperactor::port::ControlPort;
use hyperactor::proc::ActorStatusOverlay;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor_cast::cast_actor::CastDestination;
use hyperactor_config::Flattrs;
use ndslice::ViewExt as _;
use ndslice::view::Ranked as _;
use ndslice::view::Region;
use serde_multipart::Part;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use crate::ActorMeshRef;
use crate::ValueMesh;
use crate::actor_mesh::ActorMeshCastDomain;
use crate::actor_mesh::DataMeshDisplayName;
use crate::mesh_id::ActorMeshId;
use crate::resource::RankRepr;
use crate::supervision::MeshFailure;

const MAX_IN_FLIGHT_STATUS_REQUESTS: usize = 64;
/// Idle interval before a cast relay flushes a partial status batch.
const CAST_REDUCER_IDLE_TIMEOUT: Duration = Duration::from_millis(50);
/// Time without a new status reply after which a cast poll's remaining
/// members are asked directly.
const CAST_IDLE_TIMEOUT: Duration = Duration::from_secs(1);

/// Lazily owns one monitor per calling actor for a mesh and its slices.
pub(crate) struct SharedMeshMonitor {
    region: Region,
    monitor: ActorLocal<SharedMonitor>,
}

struct SharedMonitor {
    root: Arc<MonitorRoot>,
    whole_mesh: Option<Arc<MeshMonitor>>,
}

impl SharedMeshMonitor {
    /// Share one lazy monitor over views of this region.
    pub(crate) fn new(region: Region) -> Self {
        Self {
            region,
            monitor: ActorLocal::new(),
        }
    }

    /// Observe these actors through the caller's shared monitor.
    pub(crate) fn view(
        &self,
        cx: &impl context::Actor,
        domain: &ActorMeshCastDomain,
    ) -> Arc<MeshMonitor> {
        let mut entry = self.monitor.entry(cx).or_insert_with(|| SharedMonitor {
            root: MonitorRoot::spawn(cx, self.region.clone()),
            whole_mesh: None,
        });
        let monitor = entry.get_mut();
        let root = Arc::clone(&monitor.root);
        if domain.region() == &self.region {
            return monitor
                .whole_mesh
                .get_or_insert_with(|| {
                    Arc::new(MeshMonitor::view(cx, root, domain.unmaterialized(), false))
                })
                .clone();
        }
        drop(entry);
        Arc::new(MeshMonitor::view(cx, root, domain.unmaterialized(), false))
    }
}

/// Collect actor addresses in mesh rank order.
pub(crate) fn monitored_actors<A: Referable>(
    mesh: &impl ndslice::view::Ranked<Item = ActorRef<A>>,
) -> ValueMesh<ActorAddr> {
    let region = mesh.region().clone();
    let actors = (0..region.num_ranks())
        .map(|rank| {
            mesh.get(rank)
                .expect("dense mesh has a member per rank")
                .actor_addr()
                .clone()
        })
        .collect();
    ValueMesh::new(region, actors)
        .expect("actor addresses collected from a dense mesh preserve cardinality")
}

/// A liveness monitor over a set of ranked actors.
///
/// A `MeshMonitor` logically monitors one actor per rank in a region, until it
/// and every other view of its monitor actor are dropped. A monitor from
/// [`MeshMonitor::spawn_persistent`] is persistent and polls throughout; one
/// from [`MeshMonitor::spawn_dormant`] starts dormant and polls only while
/// active. Awaiting a `&MeshMonitor` resolves with the first rank failure,
/// reported as a [`MeshFailure`] that names the rank; use
/// [`MeshMonitor::guard`] to run a future until it completes or a rank fails.
pub struct MeshMonitor {
    mesh_id: Option<ActorMeshId>,
    /// The display name of each rank's actor, keyed by the monitored region.
    display_names: Option<ValueMesh<String>>,
    /// The monitor actor that this view shares with the other views of its
    /// mesh.
    root: Arc<MonitorRoot>,
    view: Arc<MonitorView>,
}

/// Owns a mesh's monitor actor, which stops once its last view drops.
struct MonitorRoot {
    handle: ActorHandle<MeshMonitorActor>,
    /// Each member's status, by rank in the mesh's region.
    statuses: watch::Receiver<MeshStatuses>,
    region: Region,
}

#[derive(Debug, Default)]
struct MeshStatuses {
    ranks: HashMap<usize, MonitorStatus>,
    /// Append-only so waiters can examine each new failure once.
    failed_ranks: Vec<usize>,
}

impl MeshStatuses {
    fn failure(&self, rank: usize) -> Option<&MonitorFailure> {
        match self.ranks.get(&rank) {
            Some(MonitorStatus::Failed(failure)) => Some(failure),
            _ => None,
        }
    }
}

impl Drop for MonitorRoot {
    fn drop(&mut self) {
        let _ = self.handle.stop("mesh monitor dropped");
    }
}

/// One view's part in its monitor actor's polls.
#[derive(Debug)]
struct MonitorView {
    domain: ActorMeshCastDomain,
    /// Each of the view's ranks in its mesh's region.
    root_ranks: Vec<usize>,
    /// The view polls while this is nonzero; persistent views hold one
    /// activation throughout.
    activations: AtomicUsize,
}

impl MonitorView {
    fn is_active(&self) -> bool {
        self.activations.load(Ordering::Acquire) > 0
    }
}

impl MonitorRoot {
    /// Spawn the monitor actor for `region` as a child of `cx`.
    fn spawn(cx: &impl context::Actor, region: Region) -> Arc<Self> {
        let (statuses_tx, statuses) = watch::channel(MeshStatuses::default());
        let handle = cx.spawn_with_label(
            "mesh_monitor",
            MeshMonitorActor {
                num_ranks: region.num_ranks(),
                subscribed: HashMap::new(),
                views: Vec::new(),
                statuses: statuses_tx,
                subscription_nonce: Uuid::new_v4(),
                poll_after: None,
                poll_task: None,
                poll_interval: hyperactor_config::global::get(ACTOR_MONITOR_POLL_INTERVAL),
                request_timeout: hyperactor_config::global::get(ACTOR_MONITOR_REQUEST_TIMEOUT),
            },
        );
        Arc::new(Self {
            handle,
            statuses,
            region,
        })
    }
}

impl MeshMonitor {
    /// Monitor each of `actors` persistently, in one monitor actor spawned as
    /// a child of `cx`.
    ///
    /// `actors` holds the actor addresses in the mesh's region, so each rank
    /// reports failures under the same rank it holds in the mesh.
    pub fn spawn_persistent(cx: &impl context::Actor, actors: ValueMesh<ActorAddr>) -> Self {
        Self::spawn(cx, domain_for(actors), true)
    }

    /// Monitor each of `actors`, starting dormant, in one monitor actor
    /// spawned as a child of `cx`.
    ///
    /// The monitor observes terminal-status notifications in either state, but
    /// polls status only while active: while a [`MeshMonitorActivation`] from
    /// [`Self::activate`] is live.
    pub fn spawn_dormant(cx: &impl context::Actor, actors: ValueMesh<ActorAddr>) -> Self {
        Self::spawn(cx, domain_for(actors), false)
    }

    /// Monitor the members of `domain` in a new monitor actor.
    pub(crate) fn spawn(
        cx: &impl context::Actor,
        domain: ActorMeshCastDomain,
        persistent: bool,
    ) -> Self {
        let root = MonitorRoot::spawn(cx, domain.region().clone());
        Self::view(cx, root, domain, persistent)
    }

    /// A view of `root`'s mesh over a region within that mesh.
    fn view(
        cx: &impl context::Actor,
        root: Arc<MonitorRoot>,
        domain: ActorMeshCastDomain,
        persistent: bool,
    ) -> Self {
        let root_ranks = root
            .region
            .remap(domain.region())
            .expect("a view's members lie in its mesh's region")
            .collect();
        let view = Arc::new(MonitorView {
            domain,
            root_ranks,
            activations: AtomicUsize::new(usize::from(persistent)),
        });
        root.handle
            .post(cx, MeshMonitorRegister(Arc::downgrade(&view)));
        Self {
            mesh_id: None,
            display_names: None,
            root,
            view,
        }
    }

    /// Identify the mesh in every failure reported by this monitor.
    pub fn with_mesh_id(mut self, mesh_id: ActorMeshId) -> Self {
        self.mesh_id = Some(mesh_id);
        self
    }

    /// Name each rank's actor in the failures reported by this monitor.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::DisplayNamesRegionMismatch`] if
    /// `display_names` does not share the monitored region.
    pub fn with_display_names(
        mut self,
        display_names: Option<ValueMesh<String>>,
    ) -> crate::Result<Self> {
        if let Some(display_names) = &display_names
            && display_names.region() != self.region()
        {
            return Err(crate::Error::DisplayNamesRegionMismatch {
                expected: self.region().clone(),
                actual: display_names.region().clone(),
            });
        }
        self.display_names = display_names;
        Ok(self)
    }

    /// Keep every rank active until the returned activation is dropped.
    ///
    /// See [`hyperactor::ActorMonitor::activate`].
    pub fn activate(&self, cx: &impl context::Actor) -> MeshMonitorActivation {
        if self.view.activations.fetch_add(1, Ordering::AcqRel) == 0 {
            self.root.handle.post(cx, MeshMonitorActivate);
        }
        MeshMonitorActivation {
            view: self.view.clone(),
        }
    }

    /// Return the monitored region.
    pub fn region(&self) -> &Region {
        self.view.domain.region()
    }

    /// Return the latest observed status for `rank`.
    pub fn status(&self, rank: usize) -> Option<ActorStatus> {
        let root_rank = *self.view.root_ranks.get(rank)?;
        Some(match self.root.statuses.borrow().ranks.get(&root_rank) {
            None | Some(MonitorStatus::Checking) => ActorStatus::Unknown,
            Some(MonitorStatus::Alive(status)) => status.clone(),
            Some(MonitorStatus::Failed(failure)) => monitor_failure_to_actor_status(failure),
        })
    }

    fn local_rank(&self, root_rank: usize) -> Option<usize> {
        let root_region = &self.root.region;
        if self.region() == root_region {
            return Some(root_rank);
        }
        let base_rank = root_region
            .slice()
            .get(root_rank)
            .expect("a reported rank lies in the root mesh");
        self.region().slice().index(base_rank).ok()
    }

    fn terminal_outcome(&self, rank: usize, statuses: &MeshStatuses) -> MonitorFailure {
        statuses
            .failure(self.view.root_ranks[rank])
            .cloned()
            .unwrap_or_else(|| MonitorFailure::MonitorStopped {
                actor_id: self
                    .view
                    .domain
                    .destinations()
                    .get(rank)
                    .expect("the rank lies in the view")
                    .actor()
                    .clone(),
            })
    }

    /// Wait for the first monitored rank to fail, reported as a [`MeshFailure`].
    ///
    /// Internal helper behind the [`IntoFuture`] impl for `&MeshMonitor` and
    /// [`Self::guard`], the public ways to observe failures. An empty monitor set
    /// never resolves: a mesh with no ranks has no rank that can fail.
    async fn wait_for_failure(&self) -> MeshFailure {
        if self.region().num_ranks() == 0 {
            return std::future::pending().await;
        }
        let mut statuses = self.root.statuses.clone();
        let mut seen = 0;
        let (rank, failure) = loop {
            {
                let table = statuses.borrow_and_update();
                let new_failures = &table.failed_ranks[seen..];
                let first = if new_failures.len() >= self.view.root_ranks.len() {
                    self.view
                        .root_ranks
                        .iter()
                        .position(|&root_rank| table.failure(root_rank).is_some())
                } else {
                    new_failures
                        .iter()
                        .filter_map(|&root_rank| self.local_rank(root_rank))
                        .min()
                };
                if let Some(rank) = first {
                    break (rank, self.terminal_outcome(rank, &table));
                }
                seen = table.failed_ranks.len();
            }
            if statuses.changed().await.is_err() {
                break (0, self.terminal_outcome(0, &statuses.borrow()));
            }
        };
        let mut failure = monitor_failure_to_mesh_failure(rank, &failure);
        failure.actor_mesh_name = self.mesh_id.as_ref().map(ToString::to_string);
        failure.event.display_name = self
            .display_names
            .as_ref()
            .and_then(|names| names.get(rank))
            .cloned();
        failure
    }

    /// Observe this region and name the failed actor in its spawn region.
    pub(crate) async fn next_supervision_event(
        &self,
        cx: &impl context::Actor,
        mesh_id: &ActorMeshId,
        display_name: Option<&DataMeshDisplayName>,
    ) -> MeshFailure {
        let _activation = self.activate(cx);
        let mut failure = self.wait_for_failure().await;
        failure.actor_mesh_name = Some(mesh_id.to_string());
        if let Some(display_name) = display_name {
            let base_rank = self
                .region()
                .slice()
                .get(failure.crashed_ranks[0])
                .expect("the failed rank lies in this monitor view");
            failure.event.display_name = Some(display_name.at_base_rank(base_rank));
        }
        failure
    }

    /// Wait until every monitored rank is terminal, returning each rank's
    /// outcome in rank order. Hold a [`MeshMonitorActivation`] while waiting so
    /// that an unreachable rank resolves with a status timeout instead of
    /// waiting for a terminal notification that never arrives.
    pub async fn wait_all_terminal(&self) -> Vec<MonitorFailure> {
        let mut statuses = self.root.statuses.clone();
        let mut remaining = self.view.root_ranks.len();
        let mut seen = 0;
        while remaining > 0 {
            {
                let table = statuses.borrow_and_update();
                remaining -= table.failed_ranks[seen..]
                    .iter()
                    .filter(|&&rank| self.local_rank(rank).is_some())
                    .count();
                seen = table.failed_ranks.len();
            }
            if remaining == 0 || statuses.changed().await.is_err() {
                break;
            }
        }
        let table = statuses.borrow();
        (0..self.view.root_ranks.len())
            .map(|rank| self.terminal_outcome(rank, &table))
            .collect()
    }

    /// Run `fut` until it completes or any monitored rank fails.
    pub async fn guard<F>(&self, fut: F) -> Result<F::Output, MeshFailure>
    where
        F: Future,
    {
        tokio::pin!(fut);
        tokio::select! {
            result = fut => Ok(result),
            failure = self.wait_for_failure() => Err(failure),
        }
    }

    /// Cast `message` and collect one response per rank unless a rank fails.
    ///
    /// `receiver` must receive exactly one response from each actor in
    /// `actor_mesh`. Responses are returned in arrival order. The outer result
    /// reports cast or mailbox errors; the inner result distinguishes all-rank
    /// completion from a monitored rank failure. This monitor must have been
    /// created from `actor_mesh`.
    pub async fn cast_and_collect<A, M, R>(
        &self,
        actor_mesh: &ActorMeshRef<A>,
        cx: &impl context::Actor,
        message: M,
        receiver: &mut PortReceiver<R>,
    ) -> crate::Result<Result<Vec<R>, MeshFailure>>
    where
        A: Referable + RemoteHandles<M>,
        M: RemoteMessage + Clone,
        R: Message,
    {
        actor_mesh.cast(cx, message)?;
        let num_ranks = actor_mesh.region().num_ranks();
        let replies = async {
            let mut replies = Vec::with_capacity(num_ranks);
            for _ in 0..num_ranks {
                replies.push(receiver.recv().await?);
            }
            Ok::<_, hyperactor::mailbox::MailboxError>(replies)
        };

        match self.guard(replies).await {
            Ok(Ok(replies)) => Ok(Ok(replies)),
            Ok(Err(error)) => Err(Box::new(error).into()),
            Err(failure) => Ok(Err(failure)),
        }
    }
}

/// Keeps a [`MeshMonitor`] active; see [`MeshMonitor::activate`].
#[must_use = "the monitor goes dormant once its last activation is dropped"]
pub struct MeshMonitorActivation {
    view: Arc<MonitorView>,
}

impl Drop for MeshMonitorActivation {
    fn drop(&mut self) {
        // The monitor actor observes the release at its next poll, so dropping
        // needs no actor context.
        self.view.activations.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Awaiting a `&MeshMonitor` resolves with the first rank failure. The borrow
/// keeps the monitors alive for the duration of the await.
impl<'a> IntoFuture for &'a MeshMonitor {
    type Output = MeshFailure;
    type IntoFuture = Pin<Box<dyn Future<Output = MeshFailure> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.wait_for_failure())
    }
}

fn monitor_failure_to_mesh_failure(rank: usize, failure: &MonitorFailure) -> MeshFailure {
    let actor_id = failure.actor_id().clone();
    let actor_status = monitor_failure_to_actor_status(failure);
    // The failed actor is identified by `event.actor_id` and the rank; the
    // monitor adds the mesh and display names it was given.
    MeshFailure {
        actor_mesh_name: None,
        event: ActorSupervisionEvent::new(actor_id, None, actor_status, None),
        crashed_ranks: vec![rank],
        // Synthesized locally from direct per-rank monitoring, not a
        // controller report.
        reporting_controller: None,
    }
}

fn monitor_failure_to_actor_status(failure: &MonitorFailure) -> ActorStatus {
    match failure {
        MonitorFailure::ActorStopped { status, .. } => status.clone(),
        MonitorFailure::ActorFailed { status, .. } if status.is_failed() => status.clone(),
        failure => ActorStatus::Failed(ActorErrorKind::SyntheticSupervision(Box::new(
            SyntheticSupervision::new(failure.actor_id().clone(), failure.clone()),
        ))),
    }
}

/// The cast domain for a standalone monitor constructed from actor addresses.
fn domain_for(actors: ValueMesh<ActorAddr>) -> ActorMeshCastDomain {
    let region = actors.region().clone();
    ActorMeshCastDomain::new(Arc::new(
        CastDestination::mesh(region, actors.values().collect())
            .expect("actor addresses from a dense mesh preserve cardinality"),
    ))
}

/// Watches the members of a mesh for one or more [`MeshMonitor`] views.
#[derive(Debug)]
struct MeshMonitorActor {
    num_ranks: usize,
    subscribed: HashMap<usize, ActorAddr>,
    views: Vec<RegisteredView>,
    /// Each member's status. A failure is final.
    statuses: watch::Sender<MeshStatuses>,
    subscription_nonce: Uuid,
    /// When the next poll is due, while the monitor polls.
    poll_after: Option<Instant>,
    poll_task: Option<JoinHandle<()>>,
    poll_interval: Duration,
    /// How long a member is asked directly for its status before it fails.
    request_timeout: Duration,
}

/// A view, and this actor's copy of its cast domain, which keeps the routing
/// handle that this actor's polls of the view materialize.
#[derive(Debug)]
struct RegisteredView {
    view: Weak<MonitorView>,
    domain: ActorMeshCastDomain,
}

/// Registers a new view; the actor forgets it once it drops.
#[derive(Debug)]
struct MeshMonitorRegister(Weak<MonitorView>);

/// A view was activated.
#[derive(Debug)]
struct MeshMonitorActivate;

/// A level-triggered prompt to poll if a poll is due. Stale or duplicate
/// ticks are harmless.
#[derive(Debug)]
struct MeshMonitorTick;

#[derive(Debug)]
enum MeshMonitorPollProgress {
    Batch {
        outcomes: Vec<(usize, MonitorStatus)>,
        applied: oneshot::Sender<()>,
    },
    Finished,
}

/// One poll target: a cast domain, and its ranks in the mesh's region.
struct PollTarget {
    domain: ActorMeshCastDomain,
    root_ranks: Vec<usize>,
}

/// One target member's slot in a cast poll.
struct CastPollRank {
    root_rank: usize,
    actor: ActorAddr,
    answered: bool,
}

/// A member's answer to one poll.
enum PollOutcome {
    /// The member's status, `None` for an unknown actor.
    Status(Option<ActorStatus>),
    /// The member did not answer a direct request in time.
    TimedOut,
}

#[async_trait]
impl Actor for MeshMonitorActor {
    async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.set_system();
        Ok(())
    }

    async fn cleanup(
        &mut self,
        this: &Instance<Self>,
        _err: Option<&hyperactor::actor::ActorError>,
    ) -> anyhow::Result<()> {
        for (&rank, actor) in &self.subscribed {
            let mut status_port = actor.status_port();
            status_port.return_undeliverable(false);
            status_port.post(
                this,
                StatusMessage::UnsubscribeTerminal {
                    subscription_id: self.subscription_id(rank),
                },
            );
        }
        Ok(())
    }
    async fn handle_undeliverable_message(
        &mut self,
        _cx: &Instance<Self>,
        reason: UndeliverableReason,
        undeliverable: Undeliverable<MessageEnvelope>,
    ) -> Result<(), anyhow::Error> {
        // A status cast that cannot reach a member leaves it to the direct
        // requests that follow each poll.
        tracing::debug!(
            dest = ?undeliverable.as_message().map(MessageEnvelope::dest),
            %reason,
            "mesh monitor: status cast undeliverable",
        );
        Ok(())
    }
}

impl Drop for MeshMonitorActor {
    fn drop(&mut self) {
        if let Some(task) = self.poll_task.take() {
            task.abort();
        }
    }
}

#[async_trait]
impl Handler<MeshMonitorRegister> for MeshMonitorActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        MeshMonitorRegister(view): MeshMonitorRegister,
    ) -> anyhow::Result<()> {
        if let Some(scope) = view.upgrade() {
            let subscriber = cx.port::<TerminalStatus>().bind();
            for (&rank, destination) in scope
                .root_ranks
                .iter()
                .zip(scope.domain.destinations().values())
            {
                let actor = destination.actor();
                let subscription_id = self.subscription_id(rank);
                if let Entry::Vacant(entry) = self.subscribed.entry(rank) {
                    entry.insert(actor.clone());
                    let mut status_port = actor.status_port();
                    status_port.return_undeliverable(false);
                    status_port.post(
                        cx,
                        StatusMessage::SubscribeTerminal {
                            subscription_id,
                            tag: Some(
                                Part::serialize(&RankRepr(Some(rank)))
                                    .expect("rank should serialize"),
                            ),
                            subscriber: subscriber.clone(),
                        },
                    );
                }
            }
            self.views.push(RegisteredView {
                view,
                domain: scope.domain.unmaterialized(),
            });
        }
        self.reconcile(cx);
        Ok(())
    }
}

#[async_trait]
impl Handler<MeshMonitorActivate> for MeshMonitorActor {
    async fn handle(&mut self, cx: &Context<Self>, _: MeshMonitorActivate) -> anyhow::Result<()> {
        self.reconcile(cx);
        Ok(())
    }
}

#[async_trait]
impl Handler<MeshMonitorTick> for MeshMonitorActor {
    async fn handle(&mut self, cx: &Context<Self>, _: MeshMonitorTick) -> anyhow::Result<()> {
        self.reconcile(cx);
        Ok(())
    }
}

#[async_trait]
impl Handler<TerminalStatus> for MeshMonitorActor {
    async fn handle(
        &mut self,
        _cx: &Context<Self>,
        TerminalStatus { tag, status }: TerminalStatus,
    ) -> anyhow::Result<()> {
        let Some(RankRepr(Some(rank))) = tag.and_then(|tag| tag.deserialized().ok()) else {
            tracing::warn!("dropping terminal notification without a rank");
            return Ok(());
        };
        if let Some(actor) = self.subscribed.get(&rank) {
            let outcome = poll_status(
                actor.clone(),
                PollOutcome::Status(status),
                self.request_timeout,
            );
            self.record([(rank, outcome)]);
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<MeshMonitorPollProgress> for MeshMonitorActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        progress: MeshMonitorPollProgress,
    ) -> anyhow::Result<()> {
        match progress {
            MeshMonitorPollProgress::Batch { outcomes, applied } => {
                self.record(outcomes);
                let _ = applied.send(());
            }
            MeshMonitorPollProgress::Finished => {
                self.poll_task.take();
                self.schedule(cx, Instant::now() + self.poll_interval);
            }
        }
        Ok(())
    }
}

impl MeshMonitorActor {
    fn subscription_id(&self, rank: usize) -> Uuid {
        Uuid::from_u128(self.subscription_nonce.as_u128() ^ rank as u128)
    }

    /// The live views with this actor's copies of their domains, forgetting
    /// dropped views.
    fn live_views(&mut self) -> Vec<(Arc<MonitorView>, ActorMeshCastDomain)> {
        self.views
            .retain(|registered| registered.view.strong_count() > 0);
        self.views
            .iter()
            .filter_map(|registered| Some((registered.view.upgrade()?, registered.domain.clone())))
            .collect()
    }

    /// The targets of a poll of the active views: the whole mesh if an active
    /// view covers it, otherwise each active view's own domain.
    fn poll_targets(&mut self) -> Vec<PollTarget> {
        let active: Vec<_> = self
            .live_views()
            .into_iter()
            .filter(|(view, _)| view.is_active())
            .collect();
        if let Some((view, domain)) = active
            .iter()
            .find(|(view, _)| view.root_ranks.len() == self.num_ranks)
        {
            return vec![PollTarget {
                domain: domain.clone(),
                root_ranks: view.root_ranks.clone(),
            }];
        }
        let mut targets: Vec<PollTarget> = Vec::new();
        for (view, domain) in active {
            if targets
                .iter()
                .all(|target| target.domain.id() != domain.id())
            {
                targets.push(PollTarget {
                    domain,
                    root_ranks: view.root_ranks.clone(),
                });
            }
        }
        targets
    }

    /// Poll the active views if a poll is due, and schedule the next one.
    fn reconcile(&mut self, cx: &Context<'_, Self>) {
        let now = Instant::now();
        if self.poll_task.is_some() || self.poll_after.is_some_and(|deadline| now < deadline) {
            return;
        }
        let mut targets = self.poll_targets();
        let statuses = self.statuses.borrow();
        targets.retain(|target| {
            target
                .root_ranks
                .iter()
                .any(|&rank| statuses.failure(rank).is_none())
        });
        drop(statuses);
        match (self.poll_after, targets.is_empty()) {
            (_, true) => self.poll_after = None,
            (None, false) => self.schedule(cx, now + DEFAULT_INITIAL_DELAY),
            (Some(_), false) => self.start_poll(cx, targets),
        }
    }

    fn schedule(&mut self, cx: &Context<'_, Self>, deadline: Instant) {
        self.poll_after = Some(deadline);
        cx.post_after(
            cx,
            MeshMonitorTick,
            deadline.saturating_duration_since(Instant::now()),
        );
    }

    fn start_poll(&mut self, cx: &Context<'_, Self>, targets: Vec<PollTarget>) {
        let this = cx.clone_for_py();
        let statuses = self.statuses.subscribe();
        let timeout = self.request_timeout;
        self.poll_task = Some(tokio::spawn(async move {
            if poll_by_cast(&this, statuses, targets, timeout).await {
                this.port::<MeshMonitorPollProgress>()
                    .post(&this, MeshMonitorPollProgress::Finished);
            }
        }));
    }

    fn record(&self, outcomes: impl IntoIterator<Item = (usize, MonitorStatus)>) {
        self.statuses.send_if_modified(|table| {
            let mut notify = false;
            for (rank, status) in outcomes {
                if table.failure(rank).is_some() {
                    continue;
                }
                if matches!(status, MonitorStatus::Failed(_)) {
                    table.failed_ranks.push(rank);
                    notify = true;
                }
                table.ranks.insert(rank, status);
            }
            // Status reads see healthy updates immediately. Waiters only
            // need to wake when a new rank fails.
            notify
        });
    }
}

/// Poll each target by cast, then ask the members that no cast reply
/// covered directly. Returns false once the monitor actor has stopped.
async fn poll_by_cast(
    cx: &Instance<MeshMonitorActor>,
    statuses: watch::Receiver<MeshStatuses>,
    targets: Vec<PollTarget>,
    timeout: Duration,
) -> bool {
    let mut casts: stream::FuturesUnordered<_> = targets
        .iter()
        .map(|target| cast_poll(cx, &statuses, target, timeout))
        .collect();
    let mut answered = HashSet::new();
    let mut unanswered = HashMap::new();
    while let Some(outcome) = casts.next().await {
        let Some(outcome) = outcome else {
            return false;
        };
        answered.extend(outcome.answered);
        unanswered.extend(outcome.unanswered);
    }
    let missing: Vec<_> = {
        let statuses = statuses.borrow();
        unanswered
            .into_iter()
            .filter(|(rank, _)| !answered.contains(rank) && statuses.failure(*rank).is_none())
            .collect()
    };
    poll_direct(cx, missing.into_iter(), timeout).await
}

/// The ranks one cast poll resolved, and those it left for direct requests.
struct CastPollOutcome {
    answered: Vec<usize>,
    unanswered: Vec<(usize, ActorAddr)>,
}

fn cast_actor(domain: &ActorMeshCastDomain, rank: usize) -> &ActorAddr {
    domain
        .destinations()
        .get(rank)
        .expect("the rank lies in the mesh")
        .actor()
}

/// Cast a status request to `target` and publish each reduced reply as it
/// arrives. Already-failed ranks get no slot, so their replies are dropped.
/// Returns `None` once the monitor actor has stopped.
async fn cast_poll(
    cx: &Instance<MeshMonitorActor>,
    statuses: &watch::Receiver<MeshStatuses>,
    target: &PollTarget,
    timeout: Duration,
) -> Option<CastPollOutcome> {
    let mut ranks: Vec<_> = {
        let statuses = statuses.borrow();
        target
            .root_ranks
            .iter()
            .enumerate()
            .map(|(rank, &root_rank)| {
                statuses.failure(root_rank).is_none().then(|| CastPollRank {
                    root_rank,
                    actor: cast_actor(&target.domain, rank).clone(),
                    answered: false,
                })
            })
            .collect()
    };
    let mut missing = ranks.iter().flatten().count();
    if missing > 0 {
        let (reply, mut replies) = context::Mailbox::mailbox(cx).open_port::<ActorStatusOverlay>();
        cast_status(
            cx,
            &target.domain,
            StatusMessage::get_status_overlay(
                reply.bind(),
                CAST_REDUCER_IDLE_TIMEOUT,
                CAST_IDLE_TIMEOUT * 2,
            ),
        );
        let mut idle_deadline = Instant::now() + CAST_IDLE_TIMEOUT;
        while missing > 0
            && let Ok(Ok(overlay)) = tokio::time::timeout_at(idle_deadline, replies.recv()).await
        {
            let mut batch = Vec::new();
            for (range, status) in overlay.runs() {
                let Some(slots) = ranks.get_mut(range.clone()) else {
                    tracing::warn!(?range, "dropping status replies outside the cast domain");
                    continue;
                };
                for rank in slots.iter_mut().flatten().filter(|rank| !rank.answered) {
                    rank.answered = true;
                    batch.push((
                        rank.root_rank,
                        poll_status(
                            rank.actor.clone(),
                            PollOutcome::Status(status.clone()),
                            timeout,
                        ),
                    ));
                }
            }
            if batch.is_empty() {
                continue;
            }
            missing -= batch.len();
            idle_deadline = Instant::now() + CAST_IDLE_TIMEOUT;
            if !publish_poll_results(cx, batch).await {
                return None;
            }
        }
    }
    let (answered, unanswered) = ranks
        .into_iter()
        .flatten()
        .partition::<Vec<_>, _>(|rank| rank.answered);
    Some(CastPollOutcome {
        answered: answered.into_iter().map(|rank| rank.root_rank).collect(),
        unanswered: unanswered
            .into_iter()
            .map(|rank| (rank.root_rank, rank.actor))
            .collect(),
    })
}

/// Cast `message` to the status port of each member of `domain`.
fn cast_status(cx: &impl context::Actor, domain: &ActorMeshCastDomain, message: StatusMessage) {
    let cast = domain
        .ensure_materialized(cx, &Flattrs::new())
        .and_then(|domain| domain.cast_control(cx, Flattrs::new(), ControlPort::Status, message));
    if let Err(error) = cast {
        tracing::warn!(%error, "mesh monitor: status cast failed");
    }
}

async fn poll_direct(
    cx: &Instance<MeshMonitorActor>,
    requests: impl Iterator<Item = (usize, ActorAddr)>,
    timeout: Duration,
) -> bool {
    let batches = stream::iter(requests)
        .map(|(rank, actor)| async move {
            let outcome = direct_status(cx, &actor, timeout).await;
            (rank, poll_status(actor, outcome, timeout))
        })
        .buffer_unordered(MAX_IN_FLIGHT_STATUS_REQUESTS)
        .ready_chunks(MAX_IN_FLIGHT_STATUS_REQUESTS);
    futures::pin_mut!(batches);
    while let Some(outcomes) = batches.next().await {
        if !publish_poll_results(cx, outcomes).await {
            return false;
        }
    }
    true
}

async fn publish_poll_results(
    cx: &Instance<MeshMonitorActor>,
    outcomes: Vec<(usize, MonitorStatus)>,
) -> bool {
    let (applied, ack) = oneshot::channel();
    cx.port::<MeshMonitorPollProgress>()
        .post(cx, MeshMonitorPollProgress::Batch { outcomes, applied });
    ack.await.is_ok()
}

fn poll_status(actor_id: ActorAddr, outcome: PollOutcome, timeout: Duration) -> MonitorStatus {
    match outcome {
        PollOutcome::Status(None) => MonitorStatus::Failed(MonitorFailure::ActorGone { actor_id }),
        PollOutcome::Status(Some(status)) => match failure_for_status(actor_id, status.clone()) {
            Some(failure) => MonitorStatus::Failed(failure),
            None => MonitorStatus::Alive(status),
        },
        PollOutcome::TimedOut => MonitorStatus::Failed(MonitorFailure::StatusRequestTimedOut {
            actor_id,
            timeout_millis: timeout.as_millis() as u64,
        }),
    }
}

fn failure_for_status(actor_id: ActorAddr, status: ActorStatus) -> Option<MonitorFailure> {
    match status {
        ActorStatus::Stopped(_) => Some(MonitorFailure::ActorStopped { actor_id, status }),
        ActorStatus::Failed(_)
        | ActorStatus::Stopping(ActorStoppingReason::Zombie(_))
        | ActorStatus::Unknown => Some(MonitorFailure::ActorFailed { actor_id, status }),
        ActorStatus::Created
        | ActorStatus::Initializing
        | ActorStatus::Client
        | ActorStatus::Idle
        | ActorStatus::Processing(_, _)
        | ActorStatus::Stopping(_) => None,
    }
}

/// Ask `actor` directly for its status, waiting up to `timeout`.
async fn direct_status(
    cx: &impl context::Actor,
    actor: &ActorAddr,
    timeout: Duration,
) -> PollOutcome {
    let (reply, receiver) = context::Mailbox::mailbox(cx).open_once_port::<Option<ActorStatus>>();
    let mut reply = reply.bind();
    reply.return_undeliverable(false);
    let mut status_port = actor.status_port();
    status_port.return_undeliverable(false);
    status_port.post(
        cx,
        StatusMessage::GetStatus {
            reply,
            delivery: None,
        },
    );
    match tokio::time::timeout(timeout, receiver.recv()).await {
        Ok(Ok(status)) => PollOutcome::Status(status),
        _ => PollOutcome::TimedOut,
    }
}

#[cfg(all(test, fbcode_build))]
mod tests {
    use std::collections::HashSet;

    use hyperactor::ActorRef;
    use hyperactor::Proc;
    use hyperactor::Uid;
    use hyperactor::id::Label;
    use hyperactor_cast::cast_actor::CAST_ACTOR_NAME;
    use hyperactor_cast::cast_actor::CastActor;
    use ndslice::Region;
    use ndslice::extent;
    use tokio::time::Duration;

    use super::*;
    use crate::testactor;

    #[test]
    fn test_monitor_verdict_is_typed() {
        let failure = MonitorFailure::StatusRequestTimedOut {
            actor_id: hyperactor::ProcAddr::singleton(
                hyperactor::channel::ChannelAddr::Local(0),
                "proc",
            )
            .actor_addr("actor"),
            timeout_millis: 20000,
        };
        let status = monitor_failure_to_actor_status(&failure);
        let ActorStatus::Failed(ActorErrorKind::SyntheticSupervision(synthetic)) = &status else {
            panic!("expected a synthetic supervision failure, got {status:?}");
        };
        assert_eq!(*synthetic.failure, failure);
        assert_eq!(synthetic.to_string(), failure.to_string());
    }

    #[tokio::test]
    async fn test_mesh_monitor_names_failed_rank() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let alive = client.spawn_with_label("rank0", testactor::TestActor);
        let stopped = client.spawn_with_label("rank1", testactor::TestActor);
        let region: Region = extent!(replicas = 2).into();
        let actors = ValueMesh::new(
            region.clone(),
            vec![alive.actor_addr().clone(), stopped.actor_addr().clone()],
        )
        .unwrap();
        let display_names = ValueMesh::new(
            region,
            vec![
                "workers{'replicas': 0/2}".to_string(),
                "workers{'replicas': 1/2}".to_string(),
            ],
        )
        .unwrap();
        let monitor = MeshMonitor::spawn_persistent(&client, actors)
            .with_display_names(Some(display_names))
            .expect("display names must share the monitored region");

        stopped
            .drain_and_stop("rank complete")
            .expect("target should accept stop");
        let failure = tokio::time::timeout(Duration::from_secs(10), &monitor)
            .await
            .expect("timed out waiting for mesh monitor failure");
        assert_eq!(failure.crashed_ranks, vec![1]);
        assert_eq!(
            failure.event.display_name.as_deref(),
            Some("workers{'replicas': 1/2}"),
            "the failure should carry the stopped rank's display name"
        );
        assert!(
            failure
                .event
                .to_string()
                .contains("workers{'replicas': 1/2}"),
            "the rendered failure should name the actor by display name: {}",
            failure.event
        );
    }

    #[tokio::test]
    async fn test_mesh_monitor_reports_rank_failure() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = client.spawn_with_label("rank0", testactor::TestActor);
        let region: Region = extent!(replicas = 1).into();
        let actors = ValueMesh::new(region, vec![target.actor_addr().clone()]).unwrap();
        let monitor = MeshMonitor::spawn_persistent(&client, actors);
        assert_eq!(monitor.status(0), Some(ActorStatus::Unknown));

        // No failure should be observed while the actor is alive.
        let mut wait = (&monitor).into_future();
        tokio::select! {
            biased;
            failure = &mut wait => panic!("unexpected failure before stop: {failure:?}"),
            _ = tokio::task::yield_now() => {}
        }

        target
            .drain_and_stop("rank complete")
            .expect("target should accept stop");

        let failure = tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("timed out waiting for mesh monitor failure");
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert!(matches!(
            failure.event.actor_status,
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));
        assert!(matches!(
            monitor.status(0).expect("rank 0 should remain monitored"),
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));

        tokio::time::timeout(Duration::from_secs(5), target)
            .await
            .expect("timed out waiting for target to stop");
    }

    #[tokio::test]
    async fn test_mesh_monitor_is_one_actor() {
        let proc = Proc::isolated();
        proc.spawn_bound_with_uid(
            Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
            CastActor::default(),
        )
        .expect("isolated test proc should spawn its CastActor");
        let client = proc.client("client");
        let targets: Vec<_> = (0..8)
            .map(|rank| client.spawn_with_label(&format!("rank{rank}"), testactor::TestActor))
            .collect();
        let actors = ValueMesh::new(
            extent!(replicas = 8).into(),
            targets
                .iter()
                .map(|target| target.actor_addr().clone())
                .collect(),
        )
        .unwrap();
        let baseline = proc.all_instance_keys().len();
        let monitor = MeshMonitor::spawn_persistent(&client, actors);
        assert_eq!(proc.all_instance_keys().len(), baseline + 1);

        // A persistent monitor's polls record every live rank.
        tokio::time::timeout(Duration::from_secs(10), async {
            while (0..8).any(|rank| monitor.status(rank) == Some(ActorStatus::Unknown)) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("polls should record every rank's status");
        assert_eq!(
            proc.all_instance_keys().len(),
            baseline + 1,
            "polling spawns no actors"
        );

        targets[5].drain_and_stop("rank complete").unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(10), &monitor)
            .await
            .expect("timed out waiting for mesh monitor failure");
        assert_eq!(failure.crashed_ranks, vec![5]);
    }

    #[tokio::test]
    async fn test_mesh_monitor_falls_back_for_missing_cast_subtree() {
        let config = hyperactor_config::global::lock();
        let _guard = config.override_key(
            crate::config::MAX_CAST_FANOUT,
            hyperactor_config::NonZeroUsize::MIN,
        );
        let client_proc = Proc::direct(
            hyperactor::channel::ChannelTransport::Unix.any(),
            "client".into(),
        )
        .unwrap();
        let client = client_proc.client("client");
        let procs: Vec<_> = (0..4)
            .map(|rank| {
                Proc::direct(
                    hyperactor::channel::ChannelTransport::Unix.any(),
                    format!("worker_{rank}"),
                )
                .unwrap()
            })
            .collect();
        let targets: Vec<_> = procs
            .iter()
            .map(|proc| proc.spawn(testactor::TestActor))
            .collect();
        let actors = ValueMesh::new(
            extent!(replicas = 4).into(),
            targets
                .iter()
                .map(|actor| actor.actor_addr().clone())
                .collect(),
        )
        .unwrap();
        // The worker procs have no CastActor, so a routed subtree cannot reply.
        let monitor = MeshMonitor::spawn_persistent(&client, actors);
        let mut saw_cast_reply_before_fallback = false;
        tokio::time::timeout(Duration::from_secs(10), async {
            while (0..4).any(|rank| monitor.status(rank) == Some(ActorStatus::Unknown)) {
                saw_cast_reply_before_fallback |= monitor.status(0) != Some(ActorStatus::Unknown)
                    && (1..4).all(|rank| monitor.status(rank) == Some(ActorStatus::Unknown));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("direct queries should recover the missing cast replies");
        // The sender delivers rank 0 itself, so its reply arrives at once,
        // while the other ranks wait out the cast idle timeout.
        assert!(
            saw_cast_reply_before_fallback,
            "the delivered rank's status should be applied before the fallback"
        );
        targets[2].drain_and_stop("rank complete").unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(10), &monitor)
            .await
            .expect("direct fallback should observe the stopped rank");
        assert_eq!(failure.crashed_ranks, vec![2]);
        assert!(matches!(
            monitor.status(2),
            Some(ActorStatus::Stopped(ref reason)) if reason == "rank complete"
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn test_first_shared_view_observes_only_selected_ranks() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let outside = client.spawn_with_label("outside", testactor::TestActor);
        let selected = client.spawn_with_label("selected", testactor::TestActor);
        let region: Region = extent!(replicas = 2).into();
        let monitor = SharedMeshMonitor::new(region.clone());
        let slice = ValueMesh::new(
            region.range("replicas", 1).unwrap(),
            vec![selected.bind::<testactor::TestActor>()],
        )
        .unwrap();
        let view = monitor.view(&client, &domain_for(monitored_actors(&slice)));
        let _activation = view.activate(&client);
        tokio::time::timeout(DEFAULT_INITIAL_DELAY + Duration::from_secs(2), async {
            while view.status(0) == Some(ActorStatus::Unknown) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the selected rank should be polled");

        outside.drain_and_stop("outside view").unwrap();
        outside.await;
        selected.drain_and_stop("inside view").unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(2), &*view)
            .await
            .expect("the selected rank should report its terminal status");
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert_eq!(
            view.root.statuses.borrow().failed_ranks,
            vec![1],
            "only the selected root rank should have a status"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_dormant_monitor_records_only_notified_ranks() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let reachable = client.spawn_with_label("reachable", testactor::TestActor);
        let other_proc = Proc::isolated();
        let unreachable = other_proc.spawn(testactor::TestActor);
        let actors = ValueMesh::new(
            extent!(replicas = 3).into(),
            vec![
                reachable.actor_addr().clone(),
                unreachable.actor_addr().clone(),
                reachable.actor_addr().clone(),
            ],
        )
        .unwrap();
        let monitor = MeshMonitor::spawn_dormant(&client, actors);
        reachable.drain_and_stop("rank complete").unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if [0, 2]
                    .into_iter()
                    .all(|rank| matches!(monitor.status(rank), Some(ActorStatus::Stopped(_))))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both ranks should get the same actor's terminal status");
        assert_eq!(monitor.status(1), Some(ActorStatus::Unknown));
    }

    #[tokio::test(start_paused = true)]
    async fn test_mesh_monitor_publishes_while_a_poll_is_pending() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let reachable = client.spawn_with_label("reachable", testactor::TestActor);
        let other_proc = Proc::isolated();
        let unreachable = other_proc.spawn(testactor::TestActor);
        let actors = ValueMesh::new(
            extent!(replicas = 2).into(),
            vec![
                reachable.actor_addr().clone(),
                unreachable.actor_addr().clone(),
            ],
        )
        .unwrap();
        let monitor = MeshMonitor::spawn_persistent(&client, actors);

        tokio::time::timeout(DEFAULT_INITIAL_DELAY + Duration::from_secs(2), async {
            while monitor.status(0) == Some(ActorStatus::Unknown) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the healthy rank should publish before the unanswered request times out");
        reachable.drain_and_stop("rank complete").unwrap();
        let failure = tokio::time::timeout(Duration::from_secs(2), &monitor)
            .await
            .expect("a pending poll should leave the monitor free to handle notifications");
        assert_eq!(failure.crashed_ranks, vec![0]);
        assert_eq!(monitor.status(1), Some(ActorStatus::Unknown));
    }

    #[tokio::test(start_paused = true)]
    async fn test_mesh_monitor_skips_unreachable_rank_after_failure() {
        let proc = Proc::isolated();
        proc.spawn_bound_with_uid(
            Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
            CastActor::default(),
        )
        .expect("isolated test proc should spawn its CastActor");
        let client = proc.client("client");
        let reachable = client.spawn_with_label("reachable", testactor::TestActor);
        let other_proc = Proc::isolated();
        let unreachable = other_proc.spawn(testactor::TestActor);
        let actors = ValueMesh::new(
            extent!(replicas = 2).into(),
            vec![
                reachable.actor_addr().clone(),
                unreachable.actor_addr().clone(),
            ],
        )
        .unwrap();
        let monitor = MeshMonitor::spawn_persistent(&client, actors);

        let failure = tokio::time::timeout(Duration::from_secs(30), &monitor)
            .await
            .expect("the monitor should time out the unreachable rank");
        assert_eq!(failure.crashed_ranks, vec![1]);

        reachable.drain_and_stop("rank complete").unwrap();
        let poll_interval = hyperactor_config::global::get(ACTOR_MONITOR_POLL_INTERVAL);
        let outcomes = tokio::time::timeout(poll_interval / 2, monitor.wait_all_terminal())
            .await
            .expect("the unreachable rank should no longer delay a poll");
        assert!(matches!(outcomes[0], MonitorFailure::ActorStopped { .. }));
        assert!(matches!(
            outcomes[1],
            MonitorFailure::StatusRequestTimedOut { .. }
        ));
    }

    #[tokio::test]
    async fn test_cast_and_collect_returns_all_replies_or_rank_failure() {
        let proc = Proc::isolated();
        proc.spawn_bound_with_uid(
            Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
            CastActor::default(),
        )
        .expect("isolated test proc should spawn its CastActor");
        let client = proc.client("client");
        let rank0 = client.spawn_with_label("rank0", testactor::TestActor);
        let rank1 = client.spawn_with_label("rank1", testactor::TestActor);
        let actor_refs: Vec<ActorRef<testactor::TestActor>> = vec![rank0.bind(), rank1.bind()];
        let expected_actor_addrs: HashSet<_> = actor_refs
            .iter()
            .map(|actor_ref| actor_ref.actor_addr().clone())
            .collect();
        let region: Region = extent!(replicas = 2).into();
        let actor_mesh = ActorMeshRef::try_new_data(
            ActorMeshId::instance(Label::new("replicas").unwrap()),
            region,
            actor_refs,
        )
        .expect("data actor mesh should be valid");
        let monitor = actor_mesh.monitor(&client);

        let (port, mut receiver) = client.open_port();
        let replies = tokio::time::timeout(
            Duration::from_secs(10),
            monitor.cast_and_collect(
                &actor_mesh,
                &client,
                testactor::GetActorId(port.bind()),
                &mut receiver,
            ),
        )
        .await
        .expect("timed out waiting for all rank replies")
        .expect("cast and receive should succeed")
        .expect("all ranks should remain alive");
        let actor_addrs: HashSet<_> = replies
            .into_iter()
            .map(|(actor_addr, _seq_info)| actor_addr)
            .collect();
        assert_eq!(actor_addrs, expected_actor_addrs);

        let (_port, mut receiver): (_, PortReceiver<()>) = client.open_port();
        let mut pending =
            std::pin::pin!(monitor.cast_and_collect(&actor_mesh, &client, (), &mut receiver,));
        tokio::select! {
            biased;
            result = &mut pending => panic!("cast unexpectedly completed: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        rank1
            .drain_and_stop("rank complete")
            .expect("rank 1 should accept stop");
        let failure = tokio::time::timeout(Duration::from_secs(10), pending)
            .await
            .expect("timed out waiting for a rank failure")
            .expect("cast should initiate")
            .expect_err("rank failure should win before all replies arrive");
        assert_eq!(failure.actor_mesh_name, Some(actor_mesh.id().to_string()));
        assert_eq!(failure.crashed_ranks, vec![1]);
        assert!(matches!(
            failure.event.actor_status,
            ActorStatus::Stopped(ref reason) if reason == "rank complete"
        ));

        rank0
            .drain_and_stop("test complete")
            .expect("rank 0 should accept stop");
        tokio::time::timeout(Duration::from_secs(5), rank0)
            .await
            .expect("timed out waiting for rank 0 to stop");
        tokio::time::timeout(Duration::from_secs(5), rank1)
            .await
            .expect("timed out waiting for rank 1 to stop");
    }
}
