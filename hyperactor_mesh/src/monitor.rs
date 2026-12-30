/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Liveness monitoring for ranked actors.
//!
//! [`MeshMonitor`] mirrors [`hyperactor::ActorMonitor`] but observes a set of
//! ranked actors rather than a single one, reporting each rank's failure as a
//! [`MeshFailure`] that names the rank. One monitor actor subscribes to every
//! member's terminal status and polls active ranks through their status ports.
//! Tagged terminal notifications update their ranks directly. Slices share
//! the monitor actor and translate failures into their own ranks.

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
use futures::TryStreamExt as _;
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
use hyperactor::TaggedStatus;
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
use hyperactor::mailbox::PortReceiver;
use hyperactor::monitor::DEFAULT_INITIAL_DELAY;
use hyperactor::monitor::MonitorFailure;
use hyperactor::monitor::MonitorStatus;
use hyperactor::monitor::SyntheticSupervision;
use hyperactor::supervision::ActorSupervisionEvent;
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
use crate::actor_mesh::ActorMeshDisplayName;
use crate::mesh_id::ActorMeshId;
use crate::resource;
use crate::resource::RankRepr;
use crate::supervision::MeshFailure;

const STATUS_BATCH_SIZE: usize = 64;

/// Lazily owns one monitor per calling actor for a mesh and its slices.
pub(crate) struct SharedMeshMonitor {
    region: Region,
    root: ActorLocal<Arc<MonitorRoot>>,
}

impl SharedMeshMonitor {
    /// Share one lazy monitor over views of this region.
    pub(crate) fn new(region: Region) -> Self {
        Self {
            region,
            root: ActorLocal::new(),
        }
    }

    /// Observe these actors through the caller's shared monitor.
    pub(crate) fn view<A: Referable>(
        &self,
        cx: &impl context::Actor,
        actors: &ValueMesh<ActorRef<A>>,
        view: &ActorLocal<Arc<MeshMonitor>>,
    ) -> Arc<MeshMonitor> {
        if let hyperactor::actor_local::Entry::Occupied(entry) = view.entry(cx) {
            return Arc::clone(entry.get());
        }
        // These slots share the caller's map, so release the root entry first.
        let root = Arc::clone(
            self.root
                .entry(cx)
                .or_insert_with(|| MonitorRoot::spawn(cx, self.region.clone()))
                .get(),
        );
        Arc::clone(
            view.entry(cx)
                .or_insert_with(|| {
                    Arc::new(MeshMonitor::view(cx, root, monitored_actors(actors), false))
                })
                .get(),
        )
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
    actors: ValueMesh<ActorAddr>,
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
        Self::spawn(cx, actors, true)
    }

    /// Monitor each of `actors`, starting dormant, in one monitor actor
    /// spawned as a child of `cx`.
    ///
    /// The monitor observes terminal-status notifications in either state, but
    /// polls status only while active: while a [`MeshMonitorActivation`] from
    /// [`Self::activate`] is live.
    pub fn spawn_dormant(cx: &impl context::Actor, actors: ValueMesh<ActorAddr>) -> Self {
        Self::spawn(cx, actors, false)
    }

    fn spawn(cx: &impl context::Actor, actors: ValueMesh<ActorAddr>, persistent: bool) -> Self {
        let root = MonitorRoot::spawn(cx, actors.region().clone());
        Self::view(cx, root, actors, persistent)
    }

    /// A view of `root`'s mesh over a region within that mesh.
    fn view(
        cx: &impl context::Actor,
        root: Arc<MonitorRoot>,
        actors: ValueMesh<ActorAddr>,
        persistent: bool,
    ) -> Self {
        let root_ranks = root
            .region
            .remap(actors.region())
            .expect("a view's members lie in its mesh's region")
            .collect();
        let view = Arc::new(MonitorView {
            actors,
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
        self.view.actors.region()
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
                    .actors
                    .get(rank)
                    .expect("the rank lies in the view")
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
        let (rank, failure) = self.first_failure().await;
        let mut failure = monitor_failure_to_mesh_failure(rank, &failure);
        failure.actor_mesh_name = self.mesh_id.as_ref().map(ToString::to_string);
        failure.event.display_name = self
            .display_names
            .as_ref()
            .and_then(|names| names.get(rank))
            .cloned();
        failure
    }

    /// Wait for the first failure among this view's ranks, including one
    /// already recorded, and return it with its rank in this view. Must not
    /// be called on an empty view.
    async fn first_failure(&self) -> (usize, MonitorFailure) {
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
        (rank, failure)
    }

    /// Observe this region and name the failed actor in its spawn region.
    pub(crate) async fn next_supervision_event(
        &self,
        cx: &impl context::Actor,
        mesh_id: &ActorMeshId,
        display_name: Option<&ActorMeshDisplayName>,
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

    /// Wait until every monitored rank's actor has started, meaning its status
    /// is past [`ActorStatus::Initializing`].
    ///
    /// Each rank's proc is asked directly for the actor's status until it
    /// starts; see [`wait_rank_started`] for how `timeout` bounds the wait.
    /// The wait also ends at the first failure this monitor records for a
    /// rank, including one recorded before the call, so a rank that already
    /// stopped or failed fails the wait at once. It does not activate the
    /// monitor: terminal notifications apply while it is dormant.
    pub async fn wait_all_started(
        &self,
        cx: &impl context::Actor,
        timeout: Duration,
    ) -> crate::Result<()> {
        let num_ranks = self.region().num_ranks();
        if num_ranks == 0 {
            return Ok(());
        }
        let polls = self
            .view
            .actors
            .values()
            .enumerate()
            .map(|(rank, actor)| async move {
                wait_rank_started(cx, &actor, timeout)
                    .await
                    .map_err(|status| (rank, status))
            });
        let polls = stream::iter(polls)
            .buffer_unordered(num_ranks)
            .try_collect::<Vec<()>>();
        let (rank, status) = tokio::select! {
            result = polls => match result {
                Ok(_) => return Ok(()),
                Err(failure) => failure,
            },
            (rank, failure) = self.first_failure() => (rank, start_failure_status(&failure)),
        };
        Err(crate::Error::ActorSpawnError {
            statuses: (rank, status).into(),
        })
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

/// The startup status that a recorded failure ends a start wait with.
fn start_failure_status(failure: &MonitorFailure) -> resource::Status {
    match failure {
        MonitorFailure::ActorStopped { .. } => resource::Status::Stopped,
        MonitorFailure::ActorGone { .. } => resource::Status::NotExist,
        MonitorFailure::StatusRequestTimedOut { timeout_millis, .. } => {
            resource::Status::Timeout(Duration::from_millis(*timeout_millis))
        }
        failure => resource::Status::Failed(failure.to_string()),
    }
}

/// Wait until `actor` has started, or return the status that ended the wait.
///
/// `timeout` mirrors the actor's supervisor, which expects its worker to link
/// within `timeout` and then to answer within `timeout` at a time. Until the
/// actor exists, its proc holds each status request, so a reply that the actor
/// does not exist normally arrives only after the proc's own timeout. An
/// earlier such reply is retried until `timeout` has passed since the wait
/// began; after that, the wait fails with [`resource::Status::NotExist`]. Once
/// the actor exists, the wait has no deadline, but each request must be
/// answered within `timeout`. An unanswered request fails the wait with
/// [`resource::Status::Timeout`], and a reply that the actor no longer exists
/// fails it with [`resource::Status::NotExist`].
async fn wait_rank_started(
    cx: &impl context::Actor,
    actor: &ActorAddr,
    timeout: Duration,
) -> Result<(), resource::Status> {
    let spawn_deadline = Instant::now() + timeout;
    let mut exists = false;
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
        let reply_deadline = if exists {
            Instant::now() + timeout
        } else {
            spawn_deadline
        };
        let status = tokio::select! {
            status = receiver.recv() => status.ok().flatten(),
            _ = tokio::time::sleep_until(reply_deadline) => {
                return Err(resource::Status::Timeout(timeout));
            }
        };
        match status {
            // The actor existed and has since been removed from its proc.
            None if exists => return Err(resource::Status::NotExist),
            // The actor has not been created yet.
            None => {}
            // The actor is still in `Actor::init`.
            Some(ActorStatus::Unknown | ActorStatus::Created | ActorStatus::Initializing) => {
                exists = true;
            }
            Some(ActorStatus::Stopping(_)) => return Err(resource::Status::Stopping),
            Some(ActorStatus::Stopped(_)) => return Err(resource::Status::Stopped),
            Some(status @ ActorStatus::Failed(_)) => {
                return Err(resource::Status::Failed(status.to_string()));
            }
            Some(_) => return Ok(()),
        }
        let next = Instant::now() + delay;
        if !exists && next >= spawn_deadline {
            tokio::time::sleep_until(spawn_deadline).await;
            return Err(resource::Status::NotExist);
        }
        tokio::time::sleep_until(next).await;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

fn monitor_failure_to_actor_status(failure: &MonitorFailure) -> ActorStatus {
    match failure {
        MonitorFailure::ActorStopped { status, .. } => status.clone(),
        MonitorFailure::ActorFailed { status, .. } if status.is_failed() => status.clone(),
        failure => ActorStatus::failed(ActorErrorKind::SyntheticSupervision(Box::new(
            SyntheticSupervision::new(failure.actor_id().clone(), failure.clone()),
        ))),
    }
}

/// Watches the members of a mesh for one or more [`MeshMonitor`] views.
#[derive(Debug)]
struct MeshMonitorActor {
    num_ranks: usize,
    subscribed: HashMap<usize, ActorAddr>,
    views: Vec<Weak<MonitorView>>,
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
            for (&rank, actor) in scope.root_ranks.iter().zip(scope.actors.values()) {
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
            self.views.push(view);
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

    /// The union of the ranks covered by active views.
    fn poll_ranks(&mut self) -> Vec<usize> {
        self.views.retain(|view| view.strong_count() > 0);
        let num_ranks = self.num_ranks;
        let mut ranks = HashSet::new();
        for view in self.views.iter().filter_map(Weak::upgrade) {
            if view.is_active() {
                if view.root_ranks.len() == num_ranks {
                    return (0..num_ranks).collect();
                }
                ranks.extend(view.root_ranks.iter().copied());
            }
        }
        ranks.into_iter().collect()
    }

    /// Poll the active views if a poll is due, and schedule the next one.
    fn reconcile(&mut self, cx: &Context<'_, Self>) {
        let now = Instant::now();
        if self.poll_task.is_some() || self.poll_after.is_some_and(|deadline| now < deadline) {
            return;
        }
        let mut ranks = self.poll_ranks();
        let statuses = self.statuses.borrow();
        ranks.retain(|&rank| statuses.failure(rank).is_none());
        drop(statuses);
        match (self.poll_after, ranks.is_empty()) {
            (_, true) => self.poll_after = None,
            (None, false) => self.schedule(cx, now + DEFAULT_INITIAL_DELAY),
            (Some(_), false) => self.start_poll(cx, ranks),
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

    fn start_poll(&mut self, cx: &Context<'_, Self>, ranks: Vec<usize>) {
        let this = cx.clone_for_py();
        let requests: Vec<_> = ranks
            .into_iter()
            .map(|rank| (rank, self.subscribed[&rank].clone()))
            .collect();
        let timeout = self.request_timeout;
        self.poll_task = Some(tokio::spawn(async move {
            if poll_direct(&this, requests.into_iter(), timeout).await {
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

async fn poll_direct(
    cx: &Instance<MeshMonitorActor>,
    requests: impl Iterator<Item = (usize, ActorAddr)>,
    timeout: Duration,
) -> bool {
    let (reply, receiver) = context::Mailbox::mailbox(cx).open_port::<TaggedStatus>();
    let mut reply = reply.bind().into_once();
    reply.return_undeliverable(false);
    let mut pending = HashMap::new();
    for (i, (rank, actor)) in requests.enumerate() {
        let mut status_port = actor.status_port();
        status_port.return_undeliverable(false);
        status_port.post(
            cx,
            StatusMessage::GetTaggedStatus {
                tag: Part::serialize(&RankRepr(Some(rank))).expect("rank should serialize"),
                reply: reply.clone(),
            },
        );
        pending.insert(rank, actor);
        if (i + 1) % STATUS_BATCH_SIZE == 0 {
            tokio::task::yield_now().await;
        }
    }

    // Start the shared deadline after dispatch so the tail gets a full timeout.
    let deadline = Instant::now() + timeout;
    let mut batches = receiver.ready_chunks(STATUS_BATCH_SIZE);
    while !pending.is_empty() {
        let Ok(Some(batch)) = tokio::time::timeout_at(deadline, batches.next()).await else {
            break;
        };
        let mut outcomes = Vec::with_capacity(batch.len());
        for response in batch {
            let Ok(TaggedStatus { tag, status }) = response else {
                return false;
            };
            if let Ok(RankRepr(Some(rank))) = tag.deserialized()
                && let Some(actor) = pending.remove(&rank)
            {
                outcomes.push((
                    rank,
                    poll_status(actor, PollOutcome::Status(status), timeout),
                ));
            }
        }
        if !outcomes.is_empty() && !publish_poll_results(cx, outcomes).await {
            return false;
        }
    }
    drop(batches);

    let outcomes = pending
        .into_iter()
        .map(|(rank, actor)| (rank, poll_status(actor, PollOutcome::TimedOut, timeout)));
    let mut batches = stream::iter(outcomes).ready_chunks(STATUS_BATCH_SIZE);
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

#[cfg(all(test, fbcode_build))]
mod tests {
    use std::collections::HashSet;

    use hyperactor::ActorRef;
    use hyperactor::Gateway;
    use hyperactor::Proc;
    use hyperactor::ProcAddr;
    use hyperactor::ProcId;
    use hyperactor::Uid;
    use hyperactor::id::Label;
    use hyperactor::mailbox::BoxedMailboxSender;
    use hyperactor::mailbox::MailboxSender;
    use hyperactor::mailbox::MessageEnvelope;
    use hyperactor::mailbox::PortHandle;
    use hyperactor::mailbox::Undeliverable;
    use hyperactor_cast::cast_actor::CAST_ACTOR_NAME;
    use hyperactor_cast::cast_actor::CastActor;
    use ndslice::Region;
    use ndslice::extent;
    use timed_test::async_timed_test;
    use tokio::sync::mpsc;
    use tokio::time::Duration;

    use super::*;
    use crate::testactor;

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
    async fn test_wait_rank_started_times_out_on_silent_proc() {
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
        let timeout = Duration::from_secs(2);
        let mut wait = std::pin::pin!(wait_rank_started(&client, &actor, timeout));
        let request = tokio::select! {
            result = &mut wait => panic!("a silent proc ended the startup wait early: {result:?}"),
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
            "silence must not end the startup wait before its deadline"
        );
        assert!(
            received.try_recv().is_err(),
            "the pending query is not retried"
        );

        let status = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("the deadline should end the startup wait")
            .expect_err("an unanswered query cannot confirm startup");
        assert_eq!(status, resource::Status::Timeout(timeout));
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_wait_all_started_ends_on_recorded_failure() {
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
        let peer = ProcAddr::new(
            ProcId::anonymous(),
            gateway.default_location().append_via(peer_uid),
        );
        let actors = ValueMesh::new(
            extent!(ranks = 2).into(),
            vec![peer.actor_addr("rank0"), peer.actor_addr("rank1")],
        )
        .unwrap();
        let monitor = MeshMonitor::spawn_dormant(&client, actors);
        let timeout = Duration::from_secs(60);

        // The peer answers no status request; only rank 1's terminal
        // notification arrives, as if its proc reported the actor stopped.
        let mut wait = std::pin::pin!(monitor.wait_all_started(&client, timeout));
        let (tag, subscriber) = loop {
            let envelope = tokio::select! {
                result = &mut wait => panic!("a silent peer ended the startup wait: {result:?}"),
                envelope = received.recv() => envelope.unwrap(),
            };
            if let StatusMessage::SubscribeTerminal {
                tag: Some(tag),
                subscriber,
                ..
            } = envelope.deserialized::<StatusMessage>().unwrap()
                && tag.deserialized::<RankRepr>().unwrap() == RankRepr(Some(1))
            {
                break (tag, subscriber);
            }
        };
        subscriber.post(
            &client,
            TerminalStatus {
                tag: Some(tag),
                status: Some(ActorStatus::Stopped("stopped by test".to_string())),
            },
        );
        let error = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("a terminal notification should end the startup wait")
            .expect_err("a stopped rank cannot start");
        let crate::Error::ActorSpawnError { statuses } = error else {
            panic!("expected startup failure, got {error}");
        };
        assert_eq!(statuses, (1, resource::Status::Stopped).into());

        let error = tokio::time::timeout(
            Duration::from_secs(1),
            monitor.wait_all_started(&client, timeout),
        )
        .await
        .expect("a recorded failure should end a later startup wait at once")
        .expect_err("a stopped rank cannot start");
        assert!(
            matches!(error, crate::Error::ActorSpawnError { .. }),
            "unexpected error: {error}"
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn test_wait_rank_started_retries_absent_actor_until_deadline() {
        let config = hyperactor_config::global::lock();
        // The proc answers that the actor does not exist without holding the
        // query.
        let _pending = config.override_key(
            hyperactor::config::PENDING_ACTOR_DELIVERY_TIMEOUT,
            Duration::ZERO,
        );
        let proc = Proc::isolated();
        let client = proc.client("client");
        let actor = proc.proc_addr().actor_addr("uncreated");
        let timeout = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        let status = wait_rank_started(&client, &actor, timeout)
            .await
            .expect_err("an absent actor cannot start");
        assert_eq!(status, resource::Status::NotExist);
        assert!(
            started.elapsed() >= timeout,
            "an absent reply before the deadline must be retried"
        );
    }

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
        let Some(ActorErrorKind::SyntheticSupervision(synthetic)) = status.error() else {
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
        let view = monitor.view(&client, &slice, &ActorLocal::new());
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
    async fn test_mesh_monitor_times_out_silent_ranks_in_one_window() {
        const SILENT_RANKS: usize = 65;
        let proc = Proc::isolated();
        let client = proc.client("client");
        let reachable = client.spawn_with_label("reachable", testactor::TestActor);
        let other_proc = Proc::isolated();
        let unreachable = other_proc.spawn(testactor::TestActor);
        let mut actors = vec![unreachable.actor_addr().clone(); SILENT_RANKS];
        actors.push(reachable.actor_addr().clone());
        let actors = ValueMesh::new(extent!(replicas = actors.len()).into(), actors).unwrap();
        let started = Instant::now();
        let monitor = MeshMonitor::spawn_persistent(&client, actors);

        let slack = Duration::from_secs(2);
        tokio::time::timeout(DEFAULT_INITIAL_DELAY + slack, async {
            while monitor.status(SILENT_RANKS) == Some(ActorStatus::Unknown) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the healthy tail rank should publish before the silent ranks time out");

        let mut statuses = monitor.root.statuses.clone();
        assert!(statuses.borrow().failed_ranks.is_empty());
        let timeout = hyperactor_config::global::get(ACTOR_MONITOR_REQUEST_TIMEOUT);
        let table = tokio::time::timeout_at(
            started + DEFAULT_INITIAL_DELAY + timeout + slack,
            statuses.wait_for(|table| table.failed_ranks.len() >= SILENT_RANKS),
        )
        .await
        .expect("all silent ranks should time out in one poll window")
        .expect("the monitor should stay alive");
        for rank in 0..SILENT_RANKS {
            assert!(
                matches!(
                    table.failure(rank),
                    Some(MonitorFailure::StatusRequestTimedOut { .. })
                ),
                "rank {rank} should time out"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_mesh_monitor_skips_unreachable_rank_after_failure() {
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
        let actor_mesh = ActorMeshRef::try_new(
            ActorMeshId::instance(Label::new("replicas").unwrap()),
            region,
            actor_refs,
        )
        .expect("actor mesh should be valid");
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
