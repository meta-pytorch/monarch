/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Actor liveness monitoring.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use derivative::Derivative;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::watch;
use tokio::time;
use typeuri::Named;
use uuid::Uuid;

use crate::Actor;
use crate::ActorAddr;
use crate::ActorHandle;
use crate::ActorRef;
use crate::Context;
use crate::Endpoint;
use crate::EndpointLocation;
use crate::Handler;
use crate::Instance;
use crate::Message;
use crate::OncePortRef;
use crate::Port;
use crate::PortRef;
use crate::RemoteMessage;
use crate::StatusMessage;
use crate::actor::ActorStatus;
use crate::actor::Referable;
use crate::config::ACTOR_MONITOR_DELIVERY_TIMEOUT;
use crate::config::ACTOR_MONITOR_POLL_INTERVAL;
use crate::config::ACTOR_MONITOR_REQUEST_TIMEOUT;
use crate::context;
use crate::mailbox::MailboxError;
use crate::mailbox::OncePortHandle;
use crate::mailbox::PortHandle;
use crate::mailbox::PortReceiver;
use crate::ordering::Sequencer;
use crate::proc::DeliveryProgressResponse;
use crate::supervision::local_fence;

const DEFAULT_INITIAL_DELAY: Duration = Duration::from_secs(2);

/// The current state of an actor monitor.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Named)]
pub enum MonitorStatus {
    /// The monitor has not completed its first status request.
    Checking,
    /// The monitored actor responded with a non-terminal status.
    Alive(ActorStatus),
    /// The monitor detected a terminal condition.
    Failed(MonitorFailure),
}
wirevalue::register_type!(MonitorStatus);

/// A failure detected by an actor monitor.
#[derive(
    thiserror::Error,
    Debug,
    Clone,
    Serialize,
    Deserialize,
    PartialEq,
    Eq,
    Named
)]
pub enum MonitorFailure {
    /// The monitored actor does not exist in the actor runtime.
    #[error("monitored actor {actor_id} is gone")]
    ActorGone {
        /// The monitored actor.
        actor_id: ActorAddr,
    },
    /// The monitored actor stopped normally.
    #[error("monitored actor {actor_id} stopped: {status}")]
    ActorStopped {
        /// The monitored actor.
        actor_id: ActorAddr,
        /// The actor's terminal status.
        status: ActorStatus,
    },
    /// The monitored actor failed.
    #[error("monitored actor {actor_id} failed: {status}")]
    ActorFailed {
        /// The monitored actor.
        actor_id: ActorAddr,
        /// The actor's terminal status.
        status: ActorStatus,
    },
    /// The status request did not complete before the monitor timeout.
    #[error("status request to monitored actor {actor_id} timed out after {timeout_millis}ms")]
    StatusRequestTimedOut {
        /// The monitored actor.
        actor_id: ActorAddr,
        /// The timeout, in milliseconds.
        timeout_millis: u64,
    },
    /// The status reply port closed before a reply arrived.
    #[error("status reply from monitored actor {actor_id} closed")]
    StatusReplyClosed {
        /// The monitored actor.
        actor_id: ActorAddr,
    },
    /// The monitored actor has not made delivery progress for messages from `from`.
    #[error(
        "delivery progress to monitored actor {actor_id} from {from} stalled for {timeout:?}: largest_sent={largest_sent}, largest_dequeueable={largest_dequeueable}"
    )]
    DeliveryProgressStalled {
        /// The monitored actor.
        actor_id: ActorAddr,
        /// The actor that sent the monitored messages.
        from: ActorAddr,
        /// Largest sequence sent by `from`.
        largest_sent: u64,
        /// Largest sequence released into the monitored actor's work queue.
        largest_dequeueable: u64,
        /// The delivery progress timeout.
        timeout: Duration,
    },
    /// The delivery progress request did not complete before the monitor timeout.
    #[error(
        "delivery progress request to monitored actor {actor_id} from {from} timed out after {timeout:?}"
    )]
    DeliveryProgressRequestTimedOut {
        /// The monitored actor.
        actor_id: ActorAddr,
        /// The actor that sent the monitored messages.
        from: ActorAddr,
        /// The delivery progress request timeout.
        timeout: Duration,
    },
    /// The monitor actor stopped before reporting a monitored failure.
    #[error("monitor for actor {actor_id} stopped before reporting a failure")]
    MonitorStopped {
        /// The monitored actor.
        actor_id: ActorAddr,
    },
}
wirevalue::register_type!(MonitorFailure);

impl MonitorFailure {
    /// The monitored actor this failure concerns. Every variant carries it.
    pub fn actor_id(&self) -> &ActorAddr {
        match self {
            MonitorFailure::ActorGone { actor_id }
            | MonitorFailure::ActorStopped { actor_id, .. }
            | MonitorFailure::ActorFailed { actor_id, .. }
            | MonitorFailure::StatusRequestTimedOut { actor_id, .. }
            | MonitorFailure::StatusReplyClosed { actor_id }
            | MonitorFailure::DeliveryProgressStalled { actor_id, .. }
            | MonitorFailure::DeliveryProgressRequestTimedOut { actor_id, .. }
            | MonitorFailure::MonitorStopped { actor_id } => actor_id,
        }
    }
}

/// Structured metadata for synthetic supervision events.
#[derive(
    thiserror::Error,
    Debug,
    Clone,
    Serialize,
    Deserialize,
    Derivative,
    Named
)]
#[derivative(PartialEq, Eq)]
#[error("{failure}")]
pub struct SyntheticSupervision {
    /// The actor whose liveness failure caused the synthetic event.
    pub subject: ActorAddr,
    /// The monitor failure that caused the event.
    pub failure: Box<MonitorFailure>,
    #[serde(skip, default = "local_fence")]
    #[derivative(PartialEq = "ignore")]
    pub(crate) local_fence: Arc<AtomicBool>,
}
wirevalue::register_type!(SyntheticSupervision);

impl SyntheticSupervision {
    /// The liveness failure `failure` of `subject`, detected outside an
    /// [`ActorSupervisor`]. Like a deserialized event, it has no monitor
    /// cancellation fence.
    pub fn new(subject: ActorAddr, failure: MonitorFailure) -> Self {
        Self {
            subject,
            failure: Box::new(failure),
            local_fence: local_fence(),
        }
    }
}

/// A handle to a child actor that monitors another actor's liveness.
#[derive(Debug)]
pub struct ActorMonitor {
    inner: Option<MonitorInner>,
}

/// A monitor that reports detected failures through actor supervision.
#[derive(Debug)]
pub struct ActorSupervisor {
    inner: Option<MonitorInner>,
}

#[derive(Debug)]
struct MonitorInner {
    target: ActorAddr,
    handle: ActorHandle<MonitorActor>,
    status: watch::Receiver<MonitorStatus>,
    cancelled: Arc<AtomicBool>,
    activations: Arc<AtomicUsize>,
}

/// Keeps an [`ActorMonitor`] active; see [`ActorMonitor::activate`].
#[derive(Debug)]
#[must_use = "the monitor goes dormant once its last activation is dropped"]
pub struct MonitorActivation {
    activations: Arc<AtomicUsize>,
}

impl Drop for MonitorActivation {
    fn drop(&mut self) {
        // The monitor actor observes the release at its next tick, so dropping
        // needs no actor context.
        self.activations.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Actor-local endpoint identifier used for delivery progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Named)]
pub enum EndpointId {
    /// Monitor all handler ports owned by an actor.
    Handler,
    /// Monitor one concrete port.
    Port(Port),
}
wirevalue::register_type!(EndpointId);

impl EndpointId {
    fn for_location(location: &EndpointLocation) -> Self {
        match location {
            EndpointLocation::Actor(_) | EndpointLocation::Local { .. } => Self::Handler,
            EndpointLocation::Port(port) => Self::Port(port.port()),
        }
    }

    fn largest_sent(&self, sequencer: &Sequencer, actor: &ActorAddr) -> u64 {
        match self {
            Self::Handler => sequencer.last_sent_to_actor(actor),
            Self::Port(port) => sequencer
                .last_sent(&actor.port_addr(port.clone()))
                .unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone)]
struct DeliveryMonitor {
    from: ActorAddr,
    sequencer: Sequencer,
    endpoint: EndpointId,
    timeout: Duration,
    last_largest_dequeueable: u64,
    last_progress_at: Option<time::Instant>,
}

impl DeliveryMonitor {
    fn new(from: ActorAddr, sequencer: Sequencer, endpoint: EndpointId, timeout: Duration) -> Self {
        Self {
            from,
            sequencer,
            endpoint,
            timeout,
            last_largest_dequeueable: 0,
            last_progress_at: None,
        }
    }
}

/// An endpoint whose owning actor can be monitored.
pub trait MonitorableEndpoint {
    /// Spawn a monitor actor for this endpoint's owning actor as a child of `cx`.
    fn monitor<C>(&self, cx: &C) -> ActorMonitor
    where
        C: context::Actor,
    {
        let location = self.monitored_location();
        let target = location.actor_addr();
        ActorMonitor::spawn_with_delivery(
            cx,
            target,
            DeliveryMonitor::new(
                context::Mailbox::mailbox(cx).actor_addr().clone(),
                cx.instance().sequencer().clone(),
                EndpointId::for_location(&location),
                hyperactor_config::global::get(ACTOR_MONITOR_DELIVERY_TIMEOUT),
            ),
        )
    }

    /// The endpoint location monitored for liveness and delivery progress.
    fn monitored_location(&self) -> EndpointLocation;
}

impl<T> MonitorableEndpoint for &T
where
    T: MonitorableEndpoint + ?Sized,
{
    fn monitor<C>(&self, cx: &C) -> ActorMonitor
    where
        C: context::Actor,
    {
        (*self).monitor(cx)
    }

    fn monitored_location(&self) -> EndpointLocation {
        (*self).monitored_location()
    }
}

impl<A> MonitorableEndpoint for ActorHandle<A>
where
    A: Actor,
{
    fn monitored_location(&self) -> EndpointLocation {
        EndpointLocation::Actor(self.actor_addr().clone())
    }
}

impl<A> MonitorableEndpoint for ActorRef<A>
where
    A: Referable,
{
    fn monitored_location(&self) -> EndpointLocation {
        EndpointLocation::Actor(self.actor_addr().clone())
    }
}

impl<M> MonitorableEndpoint for PortHandle<M>
where
    M: Message,
{
    fn monitored_location(&self) -> EndpointLocation {
        self.location().into()
    }
}

impl<M> MonitorableEndpoint for OncePortHandle<M>
where
    M: Message,
{
    fn monitored_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr().clone())
    }
}

impl<M> MonitorableEndpoint for PortRef<M>
where
    M: RemoteMessage,
{
    fn monitored_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr().clone())
    }
}

impl<M> MonitorableEndpoint for OncePortRef<M>
where
    M: RemoteMessage,
{
    fn monitored_location(&self) -> EndpointLocation {
        EndpointLocation::Port(self.port_addr().clone())
    }
}

impl ActorMonitor {
    /// Spawn a persistent monitor actor for `target` as a child of `cx`.
    ///
    /// A persistent monitor polls the target's status for as long as it runs.
    pub fn spawn_persistent<C>(cx: &C, target: ActorAddr) -> Self
    where
        C: context::Actor,
    {
        Self::spawn_with_timings(
            cx,
            target,
            DEFAULT_INITIAL_DELAY,
            hyperactor_config::global::get(ACTOR_MONITOR_POLL_INTERVAL),
            hyperactor_config::global::get(ACTOR_MONITOR_REQUEST_TIMEOUT),
            None,
            true,
        )
    }

    /// Spawn a monitor actor for `target` as a child of `cx`, starting dormant.
    ///
    /// The monitor is active, polling the target's status, while at least one
    /// [`MonitorActivation`] from [`Self::activate`] is live, and dormant
    /// otherwise. It receives the target's terminal-status notification in
    /// either state. This lets callers share one monitor across intermittent
    /// waits without polling between them.
    pub fn spawn_dormant<C>(cx: &C, target: ActorAddr) -> Self
    where
        C: context::Actor,
    {
        Self::spawn_with_timings(
            cx,
            target,
            DEFAULT_INITIAL_DELAY,
            hyperactor_config::global::get(ACTOR_MONITOR_POLL_INTERVAL),
            hyperactor_config::global::get(ACTOR_MONITOR_REQUEST_TIMEOUT),
            None,
            false,
        )
    }

    fn spawn_with_delivery<C>(cx: &C, target: ActorAddr, delivery: DeliveryMonitor) -> Self
    where
        C: context::Actor,
    {
        Self::spawn_with_timings(
            cx,
            target,
            DEFAULT_INITIAL_DELAY,
            hyperactor_config::global::get(ACTOR_MONITOR_POLL_INTERVAL),
            hyperactor_config::global::get(ACTOR_MONITOR_REQUEST_TIMEOUT),
            Some(delivery),
            true,
        )
    }

    fn spawn_with_timings<C>(
        cx: &C,
        target: ActorAddr,
        initial_delay: Duration,
        poll_interval: Duration,
        request_timeout: Duration,
        delivery: Option<DeliveryMonitor>,
        persistent: bool,
    ) -> Self
    where
        C: context::Actor,
    {
        let cancelled = Arc::new(AtomicBool::new(false));
        // A persistent monitor holds one activation that is never released, so
        // it is never dormant.
        let activations = Arc::new(AtomicUsize::new(usize::from(persistent)));
        let (status_tx, status) = watch::channel(MonitorStatus::Checking);
        let handle = cx.spawn_with_label(
            "monitor",
            MonitorActor {
                target: target.clone(),
                initial_delay,
                poll_interval,
                request_timeout,
                status_tx,
                cancelled: cancelled.clone(),
                state: MonitorState::Idle,
                supervised: false,
                delivery,
                terminal_status_subscription: None,
                activations: activations.clone(),
            },
        );
        Self {
            inner: Some(MonitorInner {
                target,
                handle,
                status,
                cancelled,
                activations,
            }),
        }
    }

    /// The actor being monitored.
    pub fn target(&self) -> &ActorAddr {
        &self.inner().target
    }

    /// Return the monitor's current status.
    pub fn status(&self) -> MonitorStatus {
        self.inner().status.borrow().clone()
    }

    async fn wait_for_failure(&self) -> MonitorFailure {
        let target = self.inner().target.clone();
        let mut status = self.inner().status.clone();
        loop {
            if let MonitorStatus::Failed(failure) = &*status.borrow() {
                return failure.clone();
            }
            if status.changed().await.is_err() {
                return MonitorFailure::MonitorStopped { actor_id: target };
            }
        }
    }

    /// Keep the monitor active, polling the target's status, until the returned
    /// activation is dropped.
    ///
    /// Activations are counted; the monitor is active while any is live. When
    /// a dormant monitor becomes active, the first poll waits for the initial
    /// delay, so short-lived waits that the terminal-status notification
    /// resolves never poll. The monitor goes dormant at its first tick after the
    /// last activation is dropped and sends no further polls; reactivating it
    /// before then keeps its current poll schedule.
    pub fn activate(&self, cx: &impl context::Actor) -> MonitorActivation {
        let inner = self.inner();
        if inner.activations.fetch_add(1, Ordering::AcqRel) == 0 {
            inner.handle.post(cx, MonitorCommand::Activate);
        }
        MonitorActivation {
            activations: inner.activations.clone(),
        }
    }

    /// Convert this monitor into one that reports detected failures through actor supervision.
    pub fn into_supervisor<C>(mut self, cx: &C) -> ActorSupervisor
    where
        C: context::Actor,
    {
        let inner = self.inner.take().expect("monitor inner should be present");
        inner.handle.post(cx, MonitorCommand::Supervise);
        ActorSupervisor { inner: Some(inner) }
    }

    /// Run `fut` until it completes or the monitor fails.
    pub async fn guard<F>(&self, fut: F) -> Result<F::Output, MonitorFailure>
    where
        F: Future,
    {
        tokio::pin!(fut);
        tokio::select! {
            result = fut => Ok(result),
            failure = self.wait_for_failure() => Err(failure),
        }
    }

    /// Receive the next message from `receiver` or return a monitor failure.
    pub async fn recv<M>(
        &self,
        receiver: &mut PortReceiver<M>,
    ) -> Result<Result<M, MailboxError>, MonitorFailure>
    where
        M: Message,
    {
        self.guard(receiver.recv()).await
    }

    fn inner(&self) -> &MonitorInner {
        self.inner
            .as_ref()
            .expect("monitor inner should be present")
    }
}

impl Drop for ActorMonitor {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            inner.cancelled.store(true, Ordering::Release);
            let _ = inner.handle.stop("monitor dropped");
        }
    }
}

impl Drop for ActorSupervisor {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            inner.cancelled.store(true, Ordering::Release);
            let _ = inner.handle.stop("supervisor dropped");
        }
    }
}

#[derive(Debug)]
struct MonitorActor {
    target: ActorAddr,
    initial_delay: Duration,
    poll_interval: Duration,
    request_timeout: Duration,
    status_tx: watch::Sender<MonitorStatus>,
    cancelled: Arc<AtomicBool>,
    state: MonitorState,
    supervised: bool,
    delivery: Option<DeliveryMonitor>,
    terminal_status_subscription: Option<Uuid>,
    activations: Arc<AtomicUsize>,
}

/// The [`MonitorActor`]'s polling state.
#[derive(Debug)]
enum MonitorState {
    /// The monitor has no scheduled or outstanding work.
    Idle,
    /// The monitor should poll at or after `deadline`.
    PollAfter { deadline: time::Instant },
    /// A [`MonitorPollActor`] is outstanding.
    Polling,
    /// A failure was recorded. The monitor no longer polls.
    Failed(Box<MonitorFailure>),
}

/// A level-triggered prompt to reconcile the monitor with its current state.
/// Stale or duplicate ticks are harmless.
#[derive(Debug)]
struct MonitorTick;

#[derive(Debug)]
struct MonitorPollActor {
    target: ActorAddr,
    request_timeout: Duration,
    monitor: ActorHandle<MonitorActor>,
    state: MonitorPollState,
}

#[derive(Debug)]
enum MonitorPollState {
    Start {
        delivery: Option<DeliveryPollRequest>,
    },
    WaitingForStatus {
        delivery: Option<PendingDeliveryPoll>,
        _reply: PortHandle<Option<ActorStatus>>,
    },
    WaitingForDelivery {
        status: Option<ActorStatus>,
        delivery: DeliveryPollRequest,
        _reply: PortHandle<DeliveryProgressResponse>,
    },
    Done,
}

#[derive(Debug)]
struct PendingDeliveryPoll {
    request: DeliveryPollRequest,
    reply: PortHandle<DeliveryProgressResponse>,
}

#[derive(Debug, Clone)]
struct DeliveryPollRequest {
    from: ActorAddr,
    sequencer: Sequencer,
    endpoint: EndpointId,
}

#[cfg(test)]
#[derive(Debug)]
struct MonitorProbe {
    reply: crate::OncePortRef<()>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Named)]
enum MonitorCommand {
    Supervise,
    Activate,
}
wirevalue::register_type!(MonitorCommand);

#[derive(Debug)]
enum MonitorPollResult {
    Status {
        status: Option<ActorStatus>,
        delivery: Option<DeliveryPollResult>,
    },
    TimedOut,
    DeliveryTimedOut {
        from: ActorAddr,
    },
}

#[derive(Debug)]
struct MonitorPollTimeout;

#[derive(Debug)]
struct MonitorStatusReply(Option<ActorStatus>);

#[derive(Debug)]
struct MonitorTerminalStatus(Option<ActorStatus>);

#[derive(Debug)]
struct MonitorDeliveryReply(DeliveryProgressResponse);

#[derive(Debug)]
struct DeliveryPollResult {
    from: ActorAddr,
    largest_sent: u64,
    response: DeliveryProgressResponse,
}

#[async_trait]
impl Actor for MonitorActor {
    async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.set_system();
        let subscriber = this
            .port::<MonitorTerminalStatus>()
            .contramap(MonitorTerminalStatus)
            .bind();
        let subscription_id = Uuid::new_v4();
        let mut status_port = self.target.status_port();
        status_port.return_undeliverable(false);
        status_port.post(
            this,
            StatusMessage::SubscribeTerminal {
                subscription_id,
                subscriber,
            },
        );
        self.terminal_status_subscription = Some(subscription_id);
        self.reconcile(this, time::Instant::now())
    }

    async fn cleanup(
        &mut self,
        this: &Instance<Self>,
        _err: Option<&crate::actor::ActorError>,
    ) -> anyhow::Result<()> {
        let Some(subscription_id) = self.terminal_status_subscription.take() else {
            return Ok(());
        };
        let mut status_port = self.target.status_port();
        status_port.return_undeliverable(false);
        status_port.post(this, StatusMessage::UnsubscribeTerminal { subscription_id });
        Ok(())
    }
}

#[async_trait]
impl Actor for MonitorPollActor {
    async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.set_system();
        self.request_status(this);
        Ok(())
    }
}

#[async_trait]
impl Handler<MonitorStatusReply> for MonitorPollActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        MonitorStatusReply(status): MonitorStatusReply,
    ) -> anyhow::Result<()> {
        let MonitorPollState::WaitingForStatus { delivery, .. } =
            std::mem::replace(&mut self.state, MonitorPollState::Done)
        else {
            panic!("monitor poll actor received status while not waiting for status");
        };
        match delivery {
            Some(delivery) => {
                self.state = MonitorPollState::WaitingForDelivery {
                    status,
                    delivery: delivery.request,
                    _reply: delivery.reply,
                };
                Ok(())
            }
            None => self.finish(
                cx,
                MonitorPollResult::Status {
                    status,
                    delivery: None,
                },
            ),
        }
    }
}

#[async_trait]
impl Handler<MonitorDeliveryReply> for MonitorPollActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        MonitorDeliveryReply(response): MonitorDeliveryReply,
    ) -> anyhow::Result<()> {
        let MonitorPollState::WaitingForDelivery {
            status, delivery, ..
        } = std::mem::replace(&mut self.state, MonitorPollState::Done)
        else {
            panic!("monitor poll actor received delivery progress while not waiting for it");
        };
        let delivery = DeliveryPollResult {
            largest_sent: delivery
                .endpoint
                .largest_sent(&delivery.sequencer, &self.target),
            from: delivery.from,
            response,
        };
        self.finish(
            cx,
            MonitorPollResult::Status {
                status,
                delivery: Some(delivery),
            },
        )
    }
}

#[async_trait]
impl Handler<MonitorPollTimeout> for MonitorPollActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        _timeout: MonitorPollTimeout,
    ) -> anyhow::Result<()> {
        let result = match &self.state {
            MonitorPollState::WaitingForStatus { .. } => Some(MonitorPollResult::TimedOut),
            MonitorPollState::WaitingForDelivery { delivery, .. } => {
                Some(MonitorPollResult::DeliveryTimedOut {
                    from: delivery.from.clone(),
                })
            }
            _ => None,
        };

        match result {
            Some(result) => self.finish(cx, result),
            None => Ok(()),
        }
    }
}

impl MonitorPollActor {
    fn request_status(&mut self, this: &Instance<Self>) {
        let MonitorPollState::Start { delivery } =
            std::mem::replace(&mut self.state, MonitorPollState::Done)
        else {
            panic!("monitor poll actor must start in the start state");
        };
        let reply = this
            .port::<MonitorStatusReply>()
            .contramap(MonitorStatusReply);
        // The poll may finish or be dropped before its replies arrive; a late
        // reply must not fail the replying proc's return path.
        let mut reply_ref = reply.bind().into_once();
        reply_ref.return_undeliverable(false);
        let (delivery_request, delivery) = match delivery {
            Some(delivery) => {
                let delivery_reply = this
                    .port::<MonitorDeliveryReply>()
                    .contramap(MonitorDeliveryReply);
                let mut delivery_reply_ref = delivery_reply.bind().into_once();
                delivery_reply_ref.return_undeliverable(false);
                (
                    Some((
                        delivery.sequencer.session_id(),
                        delivery.endpoint.clone(),
                        delivery_reply_ref,
                    )),
                    Some(PendingDeliveryPoll {
                        request: delivery,
                        reply: delivery_reply,
                    }),
                )
            }
            None => (None, None),
        };
        self.state = MonitorPollState::WaitingForStatus {
            delivery,
            _reply: reply,
        };
        self.target.status_port().post(
            this,
            StatusMessage::GetStatus {
                reply: reply_ref,
                delivery: delivery_request,
            },
        );
        this.post_after(this, MonitorPollTimeout, self.request_timeout);
    }

    fn finish(&mut self, cx: &Context<Self>, result: MonitorPollResult) -> anyhow::Result<()> {
        self.state = MonitorPollState::Done;
        self.monitor.post(cx, result);
        cx.exit("poll complete").map_err(anyhow::Error::from)
    }
}

#[async_trait]
impl Handler<MonitorTerminalStatus> for MonitorActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        MonitorTerminalStatus(status): MonitorTerminalStatus,
    ) -> anyhow::Result<()> {
        if matches!(self.state, MonitorState::Failed(_)) {
            return Ok(());
        }
        let failure = status.map_or_else(
            || MonitorFailure::ActorGone {
                actor_id: self.target.clone(),
            },
            |status| {
                self.classify_failure(status)
                    .expect("terminal status notification must contain a terminal status")
            },
        );
        self.record_failure(failure);
        self.reconcile(cx, time::Instant::now())
    }
}

#[async_trait]
impl Handler<MonitorTick> for MonitorActor {
    async fn handle(&mut self, cx: &Context<Self>, _message: MonitorTick) -> anyhow::Result<()> {
        self.reconcile(cx, time::Instant::now())
    }
}

#[async_trait]
impl Handler<MonitorPollResult> for MonitorActor {
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        message: MonitorPollResult,
    ) -> anyhow::Result<()> {
        if !matches!(self.state, MonitorState::Polling) {
            return Ok(());
        }

        let now = time::Instant::now();
        let poll_result = match message {
            MonitorPollResult::Status { status, delivery } => {
                let Some(status) = status else {
                    self.record_failure(MonitorFailure::ActorGone {
                        actor_id: self.target.clone(),
                    });
                    return self.reconcile(cx, now);
                };

                if let Some(failure) = self.classify_failure(status.clone()) {
                    Err(failure)
                } else if let Some(delivery) = delivery {
                    if matches!(delivery.response, DeliveryProgressResponse::ActorGone) {
                        Err(MonitorFailure::ActorGone {
                            actor_id: self.target.clone(),
                        })
                    } else if matches!(delivery.response, DeliveryProgressResponse::Incomplete) {
                        self.status_tx.send_replace(MonitorStatus::Alive(status));
                        Ok(())
                    } else if let Some(failure) = self.classify_delivery_failure(delivery, now) {
                        Err(failure)
                    } else {
                        self.status_tx.send_replace(MonitorStatus::Alive(status));
                        Ok(())
                    }
                } else {
                    self.status_tx.send_replace(MonitorStatus::Alive(status));
                    Ok(())
                }
            }
            MonitorPollResult::TimedOut => Err(MonitorFailure::StatusRequestTimedOut {
                actor_id: self.target.clone(),
                timeout_millis: self.request_timeout.as_millis() as u64,
            }),
            MonitorPollResult::DeliveryTimedOut { from } => {
                Err(MonitorFailure::DeliveryProgressRequestTimedOut {
                    actor_id: self.target.clone(),
                    from,
                    timeout: self.request_timeout,
                })
            }
        };

        match poll_result {
            Ok(()) => {
                self.poll_after(cx, now, self.poll_interval);
                Ok(())
            }
            Err(failure) => {
                self.record_failure(failure);
                self.reconcile(cx, now)
            }
        }
    }
}

#[cfg(test)]
#[async_trait]
impl Handler<MonitorProbe> for MonitorActor {
    async fn handle(&mut self, cx: &Context<Self>, message: MonitorProbe) -> anyhow::Result<()> {
        message.reply.post(cx, ());
        Ok(())
    }
}

#[cfg(test)]
#[async_trait]
impl Handler<MonitorProbe> for MonitorPollActor {
    async fn handle(&mut self, cx: &Context<Self>, message: MonitorProbe) -> anyhow::Result<()> {
        message.reply.post(cx, ());
        Ok(())
    }
}

#[async_trait]
impl Handler<MonitorCommand> for MonitorActor {
    async fn handle(&mut self, cx: &Context<Self>, message: MonitorCommand) -> anyhow::Result<()> {
        if matches!(message, MonitorCommand::Supervise) {
            self.supervised = true;
        }
        self.reconcile(cx, time::Instant::now())
    }
}

impl MonitorActor {
    fn is_active(&self) -> bool {
        self.activations.load(Ordering::Acquire) > 0
    }

    /// Reconcile the monitor after any event, doing nothing unless its current
    /// state admits a transition.
    fn reconcile(&mut self, this: &Instance<Self>, now: time::Instant) -> anyhow::Result<()> {
        match &self.state {
            MonitorState::Idle => {
                if self.is_active() {
                    self.poll_after(this, now, self.initial_delay);
                }
                Ok(())
            }
            MonitorState::PollAfter { deadline } => {
                if now < *deadline {
                    return Ok(());
                }
                if self.is_active() {
                    self.start_poll(this);
                } else {
                    self.state = MonitorState::Idle;
                }
                Ok(())
            }
            MonitorState::Polling => Ok(()),
            MonitorState::Failed(failure)
                if self.supervised && !self.cancelled.load(Ordering::Acquire) =>
            {
                self.fail_supervised((**failure).clone())
            }
            MonitorState::Failed(_) => Ok(()),
        }
    }

    fn poll_after(&mut self, this: &Instance<Self>, now: time::Instant, delay: Duration) {
        let deadline = now + delay;
        self.state = MonitorState::PollAfter { deadline };
        this.post_after(
            this,
            MonitorTick,
            deadline.saturating_duration_since(time::Instant::now()),
        );
    }

    fn start_poll(&mut self, this: &Instance<Self>) {
        self.state = MonitorState::Polling;
        this.spawn_with_label(
            "monitor_poll",
            MonitorPollActor {
                target: self.target.clone(),
                request_timeout: self.request_timeout,
                monitor: this.handle(),
                state: MonitorPollState::Start {
                    delivery: self.delivery.as_ref().map(|delivery| DeliveryPollRequest {
                        from: delivery.from.clone(),
                        sequencer: delivery.sequencer.clone(),
                        endpoint: delivery.endpoint.clone(),
                    }),
                },
            },
        );
    }

    fn classify_failure(&self, status: ActorStatus) -> Option<MonitorFailure> {
        match status {
            ActorStatus::Stopped(_) => Some(MonitorFailure::ActorStopped {
                actor_id: self.target.clone(),
                status,
            }),
            ActorStatus::Failed(_)
            | ActorStatus::Stopping(crate::actor::ActorStoppingReason::Zombie(_))
            | ActorStatus::Unknown => Some(MonitorFailure::ActorFailed {
                actor_id: self.target.clone(),
                status,
            }),
            ActorStatus::Created
            | ActorStatus::Initializing
            | ActorStatus::Client
            | ActorStatus::Idle
            | ActorStatus::Processing(_, _)
            | ActorStatus::Stopping(_) => None,
        }
    }

    fn classify_delivery_failure(
        &mut self,
        result: DeliveryPollResult,
        now: time::Instant,
    ) -> Option<MonitorFailure> {
        let delivery = self
            .delivery
            .as_mut()
            .expect("delivery poll result requires delivery monitor state");
        let DeliveryProgressResponse::Progress(progress) = result.response else {
            return None;
        };

        let largest_dequeueable = progress.largest_dequeueable_sequence;
        let is_caught_up = largest_dequeueable >= result.largest_sent;
        let made_progress = largest_dequeueable > delivery.last_largest_dequeueable;

        if is_caught_up || made_progress {
            delivery.last_largest_dequeueable = largest_dequeueable;
            delivery.last_progress_at = Some(now);
            return None;
        }

        if largest_dequeueable < result.largest_sent {
            let last_progress_at = delivery.last_progress_at.get_or_insert(now);
            if now.duration_since(*last_progress_at) >= delivery.timeout {
                return Some(MonitorFailure::DeliveryProgressStalled {
                    actor_id: self.target.clone(),
                    from: result.from,
                    largest_sent: result.largest_sent,
                    largest_dequeueable,
                    timeout: delivery.timeout,
                });
            }
        }

        None
    }

    fn record_failure(&mut self, failure: MonitorFailure) {
        self.state = MonitorState::Failed(Box::new(failure.clone()));
        self.status_tx.send_replace(MonitorStatus::Failed(failure));
    }

    fn fail_supervised(&self, failure: MonitorFailure) -> anyhow::Result<()> {
        anyhow::bail!(crate::actor::ActorErrorKind::SyntheticSupervision(
            Box::new(SyntheticSupervision {
                subject: self.target.clone(),
                failure: Box::new(failure),
                local_fence: self.cancelled.clone(),
            },)
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::time;

    use super::*;
    use crate as hyperactor;
    use crate::Proc;
    use crate::actor::ActorErrorKind;
    use crate::config;
    use crate::ordering::DeliveryProgress;
    use crate::port::Port;
    use crate::supervision::ActorSupervisionEvent;

    #[derive(Debug, typeuri::Named)]
    struct TestActor;

    #[async_trait]
    impl Actor for TestActor {}

    impl crate::actor::Referable for TestActor {}

    #[derive(Debug, Clone, Serialize, Deserialize, Named)]
    struct DeliveryTestMsg;

    #[derive(Debug)]
    #[hyperactor::export(handlers = [DeliveryTestMsg])]
    struct DeliveryTestActor;

    #[async_trait]
    impl Actor for DeliveryTestActor {}

    #[async_trait]
    impl Handler<DeliveryTestMsg> for DeliveryTestActor {
        async fn handle(
            &mut self,
            _cx: &Context<Self>,
            _message: DeliveryTestMsg,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct SupervisorActor {
        target: ActorAddr,
        ready: Option<crate::OncePortRef<ActorAddr>>,
        events: crate::PortRef<ActorSupervisionEvent>,
        supervisor: Option<ActorSupervisor>,
    }

    #[derive(Debug)]
    struct ConvertFailedMonitorActor {
        target: ActorAddr,
        ready: Option<crate::OncePortRef<ActorAddr>>,
        events: crate::PortRef<ActorSupervisionEvent>,
        supervisor: Option<ActorSupervisor>,
    }

    #[derive(Debug)]
    struct DropSupervisorActor {
        target: ActorAddr,
        ready: Option<crate::OncePortRef<ActorAddr>>,
        events: crate::PortRef<ActorSupervisionEvent>,
    }

    #[derive(Debug)]
    struct DropQueuedSupervisorActor {
        target: ActorHandle<TestActor>,
        ready: Option<crate::OncePortRef<()>>,
        events: crate::PortRef<ActorSupervisionEvent>,
    }

    /// Supervises `target` through a monitor and leaves supervision events
    /// to the default handler, which declines failures.
    #[derive(Debug)]
    struct DecliningSupervisorActor {
        target: ActorAddr,
        ready: Option<crate::OncePortRef<()>>,
        supervisor: Option<ActorSupervisor>,
    }

    #[derive(Debug)]
    struct RecordingParent {
        events: crate::PortRef<ActorSupervisionEvent>,
    }

    /// Keeps a [`RecordingParent`] busy, so that supervision events queue.
    #[derive(Debug)]
    struct Pause(Duration);

    #[async_trait]
    impl Actor for DecliningSupervisorActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let monitor = ActorMonitor::spawn_with_timings(
                this,
                self.target.clone(),
                Duration::ZERO,
                Duration::from_millis(10),
                Duration::from_millis(50),
                None,
                true,
            );
            self.supervisor = Some(monitor.into_supervisor(this));
            self.ready
                .take()
                .expect("ready port should be present")
                .post(this, ());
            Ok(())
        }
    }

    #[async_trait]
    impl Actor for RecordingParent {
        async fn handle_supervision_event(
            &mut self,
            this: &Instance<Self>,
            event: &ActorSupervisionEvent,
        ) -> anyhow::Result<bool> {
            self.events.post(this, event.clone());
            Ok(true)
        }
    }

    #[async_trait]
    impl Handler<Pause> for RecordingParent {
        async fn handle(
            &mut self,
            _cx: &crate::Context<Self>,
            message: Pause,
        ) -> anyhow::Result<()> {
            time::sleep(message.0).await;
            Ok(())
        }
    }

    #[async_trait]
    impl Actor for SupervisorActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let monitor = ActorMonitor::spawn_with_timings(
                this,
                self.target.clone(),
                Duration::ZERO,
                Duration::from_millis(10),
                Duration::from_millis(50),
                None,
                true,
            );
            let monitor_id = monitor
                .inner
                .as_ref()
                .expect("monitor inner should be present")
                .handle
                .actor_addr()
                .clone();
            self.supervisor = Some(monitor.into_supervisor(this));
            self.ready
                .take()
                .expect("ready port should be present")
                .post(this, monitor_id);
            Ok(())
        }

        async fn handle_supervision_event(
            &mut self,
            this: &Instance<Self>,
            event: &ActorSupervisionEvent,
        ) -> anyhow::Result<bool> {
            self.events.post(this, event.clone());
            Ok(true)
        }
    }

    #[async_trait]
    impl Actor for ConvertFailedMonitorActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let monitor = ActorMonitor::spawn_with_timings(
                this,
                self.target.clone(),
                Duration::ZERO,
                Duration::from_millis(10),
                Duration::from_millis(50),
                None,
                true,
            );
            let monitor_id = monitor
                .inner
                .as_ref()
                .expect("monitor inner should be present")
                .handle
                .actor_addr()
                .clone();
            let _failure = monitor.wait_for_failure().await;
            self.supervisor = Some(monitor.into_supervisor(this));
            self.ready
                .take()
                .expect("ready port should be present")
                .post(this, monitor_id);
            Ok(())
        }

        async fn handle_supervision_event(
            &mut self,
            this: &Instance<Self>,
            event: &ActorSupervisionEvent,
        ) -> anyhow::Result<bool> {
            self.events.post(this, event.clone());
            Ok(true)
        }
    }

    #[async_trait]
    impl Actor for DropSupervisorActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let monitor = ActorMonitor::spawn_with_timings(
                this,
                self.target.clone(),
                Duration::ZERO,
                Duration::from_millis(10),
                Duration::from_millis(50),
                None,
                true,
            );
            let monitor_id = monitor
                .inner
                .as_ref()
                .expect("monitor inner should be present")
                .handle
                .actor_addr()
                .clone();
            drop(monitor.into_supervisor(this));
            self.ready
                .take()
                .expect("ready port should be present")
                .post(this, monitor_id);
            Ok(())
        }

        async fn handle_supervision_event(
            &mut self,
            this: &Instance<Self>,
            event: &ActorSupervisionEvent,
        ) -> anyhow::Result<bool> {
            self.events.post(this, event.clone());
            Ok(true)
        }
    }

    #[async_trait]
    impl Actor for DropQueuedSupervisorActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            let monitor = ActorMonitor::spawn_with_timings(
                this,
                self.target.actor_addr().clone(),
                Duration::ZERO,
                Duration::from_millis(10),
                Duration::from_millis(50),
                None,
                true,
            );
            let supervisor = monitor.into_supervisor(this);
            let mut status = supervisor
                .inner
                .as_ref()
                .expect("supervisor inner should be present")
                .status
                .clone();

            self.target.drain_and_stop("done").unwrap();

            loop {
                if matches!(*status.borrow(), MonitorStatus::Failed(_)) {
                    break;
                }
                status.changed().await?;
            }

            drop(supervisor);
            self.ready
                .take()
                .expect("ready port should be present")
                .post(this, ());
            Ok(())
        }

        async fn handle_supervision_event(
            &mut self,
            this: &Instance<Self>,
            event: &ActorSupervisionEvent,
        ) -> anyhow::Result<bool> {
            self.events.post(this, event.clone());
            Ok(true)
        }
    }

    fn short_monitor(client: &crate::Client, target: ActorAddr) -> ActorMonitor {
        ActorMonitor::spawn_with_timings(
            client,
            target,
            Duration::ZERO,
            Duration::from_millis(10),
            Duration::from_millis(50),
            None,
            true,
        )
    }

    fn short_delivery_monitor(client: &crate::Client, target: ActorAddr) -> ActorMonitor {
        ActorMonitor::spawn_with_timings(
            client,
            target.clone(),
            Duration::ZERO,
            Duration::from_millis(10),
            Duration::from_millis(50),
            Some(DeliveryMonitor::new(
                context::Mailbox::mailbox(client).actor_addr().clone(),
                client.sequencer().clone(),
                EndpointId::Handler,
                Duration::from_millis(50),
            )),
            true,
        )
    }

    fn monitor_actor_for_delivery(target: ActorAddr, delivery: DeliveryMonitor) -> MonitorActor {
        let (status_tx, _status_rx) = watch::channel(MonitorStatus::Checking);
        MonitorActor {
            target,
            initial_delay: Duration::ZERO,
            poll_interval: Duration::from_millis(10),
            request_timeout: Duration::from_millis(50),
            status_tx,
            cancelled: Arc::new(AtomicBool::new(false)),
            state: MonitorState::Idle,
            supervised: false,
            delivery: Some(delivery),
            terminal_status_subscription: None,
            activations: Arc::new(AtomicUsize::new(1)),
        }
    }

    async fn wait_for_alive(monitor: &ActorMonitor) -> ActorStatus {
        let deadline = time::Instant::now() + Duration::from_secs(5);
        loop {
            if let MonitorStatus::Alive(status) = monitor.status() {
                return status;
            }
            assert!(
                time::Instant::now() < deadline,
                "timed out waiting for monitor to report alive"
            );
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn test_monitor_reports_alive_actor() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let monitor = short_monitor(&client, handle.actor_addr().clone());

        assert!(matches!(
            wait_for_alive(&monitor).await,
            ActorStatus::Idle | ActorStatus::Processing(_, _)
        ));
    }

    #[tokio::test]
    async fn test_monitor_reports_nonexistent_actor() {
        let config = hyperactor_config::global::lock();
        let _config_guard = config.override_key(
            crate::config::PENDING_ACTOR_DELIVERY_TIMEOUT,
            Duration::ZERO,
        );
        let proc = Proc::isolated();
        let client = proc.client("client");
        let missing = proc.proc_addr().actor_addr("missing");
        let monitor = short_monitor(&client, missing.clone());

        assert_eq!(
            monitor.wait_for_failure().await,
            MonitorFailure::ActorGone { actor_id: missing }
        );
    }

    #[tokio::test]
    async fn test_monitor_fallback_poll_respects_initial_delay() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            unreachable.clone(),
            Duration::from_millis(100),
            Duration::from_millis(10),
            Duration::from_millis(50),
            None,
            true,
        );

        assert!(
            time::timeout(Duration::from_millis(20), monitor.wait_for_failure())
                .await
                .is_err()
        );
        assert_eq!(
            monitor.wait_for_failure().await,
            MonitorFailure::StatusRequestTimedOut {
                actor_id: unreachable,
                timeout_millis: 50,
            }
        );
    }

    #[tokio::test]
    async fn test_monitor_is_a_system_actor() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let monitor = short_monitor(&client, handle.actor_addr().clone());

        wait_for_alive(&monitor).await;
        assert!(monitor.inner.as_ref().unwrap().handle.cell().is_system());
    }

    #[test]
    fn test_default_initial_delay_is_two_seconds() {
        assert_eq!(DEFAULT_INITIAL_DELAY, Duration::from_secs(2));
    }

    #[tokio::test]
    async fn test_dropping_monitor_before_first_tick_is_noop() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let missing = proc.proc_addr().actor_addr("missing");
        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            missing,
            Duration::from_millis(200),
            Duration::from_millis(10),
            Duration::from_millis(50),
            None,
            true,
        );
        let mut status = monitor
            .inner
            .as_ref()
            .expect("monitor inner should be present")
            .status
            .clone();

        drop(monitor);

        time::timeout(Duration::from_secs(1), async {
            while status.changed().await.is_ok() {}
        })
        .await
        .expect("monitor actor should stop when monitor handle is dropped");
        assert_eq!(*status.borrow(), MonitorStatus::Checking);

        time::sleep(Duration::from_millis(250)).await;
        assert_eq!(*status.borrow(), MonitorStatus::Checking);
    }

    #[tokio::test]
    async fn test_monitor_reports_stopped_actor() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let actor_id = handle.actor_addr().clone();
        let monitor = short_monitor(&client, actor_id.clone());

        handle.drain_and_stop("done").unwrap();

        assert_eq!(
            monitor.wait_for_failure().await,
            MonitorFailure::ActorStopped {
                actor_id,
                status: ActorStatus::Stopped("done".to_string()),
            }
        );
    }

    #[tokio::test]
    async fn test_default_monitor_uses_terminal_status_notification() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let actor_id = handle.actor_addr().clone();
        let monitor = ActorMonitor::spawn_persistent(&client, actor_id.clone());
        let mut monitor_actor_status = monitor
            .inner
            .as_ref()
            .expect("monitor inner should be present")
            .handle
            .status();
        monitor_actor_status
            .wait_for(|status| matches!(status, ActorStatus::Idle))
            .await
            .expect("monitor actor should finish initialization");
        assert_eq!(
            proc.terminal_status_subscriber_count(handle.actor_addr().id()),
            1,
            "monitor initialization should register its status subscriber"
        );

        handle.drain_and_stop("done").unwrap();

        assert_eq!(
            time::timeout(Duration::from_millis(200), monitor.wait_for_failure())
                .await
                .expect("terminal status notification should beat the initial poll delay"),
            MonitorFailure::ActorStopped {
                actor_id,
                status: ActorStatus::Stopped("done".to_string()),
            }
        );
    }

    #[tokio::test]
    async fn test_dormant_monitor_observes_terminal_status() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let actor_id = handle.actor_addr().clone();
        let monitor = ActorMonitor::spawn_dormant(&client, actor_id.clone());
        monitor
            .inner()
            .handle
            .status()
            .wait_for(|status| matches!(status, ActorStatus::Idle))
            .await
            .expect("monitor actor should finish initialization");

        handle.drain_and_stop("done").unwrap();

        let expected = MonitorFailure::ActorStopped {
            actor_id,
            status: ActorStatus::Stopped("done".to_string()),
        };
        assert_eq!(
            time::timeout(Duration::from_secs(1), monitor.wait_for_failure())
                .await
                .expect("dormant monitor should still receive terminal status"),
            expected
        );

        // Reactivation applies the initial delay only to polling; a recorded
        // failure is returned immediately.
        let _activation = monitor.activate(&client);
        assert_eq!(
            time::timeout(Duration::from_millis(100), monitor.wait_for_failure())
                .await
                .expect("failed monitor should resolve without waiting for a poll"),
            expected
        );
    }

    #[tokio::test]
    async fn test_monitor_polls_only_while_active() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            unreachable.clone(),
            Duration::from_millis(100),
            Duration::from_millis(10),
            Duration::from_millis(50),
            None,
            false,
        );

        monitor.inner().handle.post(&client, MonitorTick);

        // Only polling can detect an unreachable target, so no failure means no
        // poll was sent. A tick while idle must not change that.
        assert!(
            time::timeout(Duration::from_millis(300), monitor.wait_for_failure())
                .await
                .is_err(),
            "dormant monitor should not poll"
        );

        // Release the activation after its first tick is scheduled but before it
        // fires; the tick must find no activation and return to dormancy.
        let activation = monitor.activate(&client);
        monitor.inner().handle.post(&client, MonitorTick);
        time::sleep(Duration::from_millis(20)).await;
        drop(activation);
        assert!(
            time::timeout(Duration::from_millis(300), monitor.wait_for_failure())
                .await
                .is_err(),
            "monitor should not poll after its last activation is released"
        );

        let _activation = monitor.activate(&client);
        assert_eq!(
            time::timeout(Duration::from_secs(5), monitor.wait_for_failure())
                .await
                .expect("reactivated monitor should poll"),
            MonitorFailure::StatusRequestTimedOut {
                actor_id: unreachable,
                timeout_millis: 50,
            }
        );
    }

    #[tokio::test]
    async fn test_monitor_guard_returns_operation_success() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let monitor = short_monitor(&client, handle.actor_addr().clone());

        let result: Result<Result<u64, &'static str>, MonitorFailure> =
            monitor.guard(async { Ok(123u64) }).await;

        assert_eq!(result, Ok(Ok(123)));
    }

    #[tokio::test]
    async fn test_monitor_guard_returns_monitor_failure() {
        let config = hyperactor_config::global::lock();
        let _config_guard = config.override_key(
            crate::config::PENDING_ACTOR_DELIVERY_TIMEOUT,
            Duration::ZERO,
        );
        let proc = Proc::isolated();
        let client = proc.client("client");
        let missing = proc.proc_addr().actor_addr("missing");
        let monitor = short_monitor(&client, missing.clone());

        let result: Result<Result<(), &'static str>, MonitorFailure> =
            monitor.guard(std::future::pending()).await;

        assert_eq!(result, Err(MonitorFailure::ActorGone { actor_id: missing }));
    }

    #[tokio::test]
    async fn test_actor_ref_is_monitorable() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let actor_ref = ActorRef::<TestActor>::attest(handle.actor_addr().clone());
        let monitor = actor_ref.monitor(&client);

        assert_eq!(monitor.target(), handle.actor_addr());
        assert!(matches!(
            wait_for_alive(&monitor).await,
            ActorStatus::Idle | ActorStatus::Processing(_, _)
        ));
    }

    #[tokio::test]
    async fn test_ports_are_monitorable_by_owner_actor() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (port, _rx) = client.open_port::<u64>();
        let port_ref = port.bind();
        let (once_port, _once_rx) = client.open_once_port::<u64>();
        let once_port_ref = once_port.bind();

        assert_eq!(port.monitor(&client).target(), client.self_addr());
        assert_eq!(port_ref.monitor(&client).target(), client.self_addr());
        assert_eq!(once_port_ref.monitor(&client).target(), client.self_addr());
    }

    #[tokio::test]
    async fn test_monitor_recv_returns_message() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let monitor = handle.monitor(&client);
        let (port, mut rx) = client.open_port::<u64>();

        port.post(&client, 123);

        assert!(matches!(monitor.recv(&mut rx).await, Ok(Ok(123))));
    }

    #[tokio::test]
    async fn test_monitor_recv_returns_monitor_failure() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(TestActor);
        let actor_id = handle.actor_addr().clone();
        let monitor = handle.monitor(&client);
        let (_port, mut rx) = client.open_port::<u64>();

        handle.drain_and_stop("done").unwrap();

        match monitor.recv(&mut rx).await {
            Err(MonitorFailure::ActorStopped {
                actor_id: failed_actor_id,
                status,
            }) => {
                assert_eq!(failed_actor_id, actor_id);
                assert_eq!(status, ActorStatus::Stopped("done".to_string()));
            }
            other => panic!("expected monitor failure, got {other:?}"),
        }
    }

    #[test]
    fn test_delivery_progress_advancing_while_behind_does_not_fail() {
        let proc = Proc::isolated();
        let target = proc.proc_addr().actor_addr("target");
        let from = proc.proc_addr().actor_addr("sender");
        let delivery = DeliveryMonitor::new(
            from.clone(),
            Sequencer::new(uuid::Uuid::now_v7()),
            EndpointId::Handler,
            Duration::from_millis(50),
        );
        let mut monitor = monitor_actor_for_delivery(target, delivery);
        let delivery = monitor
            .delivery
            .as_mut()
            .expect("delivery monitor should be present");
        let now = time::Instant::now();
        delivery.last_largest_dequeueable = 1;
        delivery.last_progress_at = Some(now - Duration::from_millis(100));

        assert!(
            monitor
                .classify_delivery_failure(
                    DeliveryPollResult {
                        from,
                        largest_sent: 10,
                        response: DeliveryProgressResponse::Progress(DeliveryProgress {
                            largest_dequeueable_sequence: 2,
                        }),
                    },
                    now
                )
                .is_none()
        );
    }

    #[test]
    fn test_delivery_progress_increasing_sent_only_does_not_reset_stall() {
        let proc = Proc::isolated();
        let target = proc.proc_addr().actor_addr("target");
        let from = proc.proc_addr().actor_addr("sender");
        let delivery = DeliveryMonitor::new(
            from.clone(),
            Sequencer::new(uuid::Uuid::now_v7()),
            EndpointId::Handler,
            Duration::from_millis(50),
        );
        let mut monitor = monitor_actor_for_delivery(target.clone(), delivery);
        let delivery = monitor
            .delivery
            .as_mut()
            .expect("delivery monitor should be present");
        let now = time::Instant::now();
        delivery.last_largest_dequeueable = 1;
        delivery.last_progress_at = Some(now - Duration::from_millis(100));

        assert_eq!(
            monitor.classify_delivery_failure(
                DeliveryPollResult {
                    from: from.clone(),
                    largest_sent: 10,
                    response: DeliveryProgressResponse::Progress(DeliveryProgress {
                        largest_dequeueable_sequence: 1,
                    }),
                },
                now
            ),
            Some(MonitorFailure::DeliveryProgressStalled {
                actor_id: target,
                from,
                largest_sent: 10,
                largest_dequeueable: 1,
                timeout: Duration::from_millis(50),
            })
        );
    }

    #[tokio::test]
    async fn test_healthy_bound_port_delivery_does_not_stall() {
        let config = hyperactor_config::global::lock();
        let _g = config.override_key(config::ENABLE_DEST_ACTOR_REORDERING_BUFFER, true);

        let proc = Proc::isolated();
        let client = proc.client("client");
        let (port, mut rx) = client.open_port::<u64>();
        let port_ref = port.bind();
        let delivery_timeout = Duration::from_millis(50);

        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            port_ref.port_addr().actor_addr(),
            Duration::ZERO,
            Duration::from_millis(10),
            Duration::from_millis(50),
            Some(DeliveryMonitor::new(
                context::Mailbox::mailbox(&client).actor_addr().clone(),
                client.sequencer().clone(),
                EndpointId::Port(port_ref.port_addr().port()),
                delivery_timeout,
            )),
            true,
        );

        port_ref.post(&client, 123);
        assert_eq!(rx.recv().await.expect("port delivery should succeed"), 123);

        if let Ok(failure) = time::timeout(delivery_timeout * 3, monitor.wait_for_failure()).await {
            panic!("healthy port delivery was reported as failed: {failure:?}");
        }
    }

    #[tokio::test]
    async fn test_monitor_reports_delivery_progress_stalled() {
        let config = hyperactor_config::global::lock();
        let _g = config.override_key(config::ENABLE_DEST_ACTOR_REORDERING_BUFFER, true);

        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(DeliveryTestActor);
        let target = handle.actor_addr().clone();
        let _actor_ref: ActorRef<DeliveryTestActor> = handle.bind();
        let handler_port = target.port_addr(Port::handler::<DeliveryTestMsg>());

        let _ = client.sequencer().assign_seq(&handler_port);
        let monitor = short_delivery_monitor(&client, target.clone());
        handle.post(&client, DeliveryTestMsg);

        assert_eq!(
            monitor.wait_for_failure().await,
            MonitorFailure::DeliveryProgressStalled {
                actor_id: target,
                from: context::Mailbox::mailbox(&client).actor_addr().clone(),
                largest_sent: 2,
                largest_dequeueable: 0,
                timeout: Duration::from_millis(50),
            }
        );
    }

    #[tokio::test]
    async fn test_monitor_skips_delivery_progress_when_reordering_is_disabled() {
        let config = hyperactor_config::global::lock();
        let _g = config.override_key(config::ENABLE_DEST_ACTOR_REORDERING_BUFFER, false);

        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(DeliveryTestActor);
        let target = handle.actor_addr().clone();
        let _actor_ref: ActorRef<DeliveryTestActor> = handle.bind();
        let monitor = short_delivery_monitor(&client, target);

        handle.post(&client, DeliveryTestMsg);
        let _ = wait_for_alive(&monitor).await;
        time::sleep(Duration::from_millis(100)).await;

        assert!(matches!(monitor.status(), MonitorStatus::Alive(_)));
    }

    #[tokio::test]
    async fn test_monitor_times_out_when_status_proc_is_unreachable() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let monitor = short_monitor(&client, unreachable.clone());

        assert_eq!(
            monitor.wait_for_failure().await,
            MonitorFailure::StatusRequestTimedOut {
                actor_id: unreachable,
                timeout_millis: 50,
            }
        );
    }

    #[tokio::test]
    async fn test_monitor_uses_configured_request_timeout() {
        let config = hyperactor_config::global::lock();
        let _config_guard =
            config.override_key(ACTOR_MONITOR_REQUEST_TIMEOUT, Duration::from_millis(50));
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let actor_ref = ActorRef::<TestActor>::attest(unreachable.clone());
        let monitors = [
            ActorMonitor::spawn_persistent(&client, unreachable.clone()),
            ActorMonitor::spawn_dormant(&client, unreachable.clone()),
            actor_ref.monitor(&client),
        ];
        let _activation = monitors[1].activate(&client);

        for monitor in &monitors {
            assert_eq!(
                time::timeout(Duration::from_secs(5), monitor.wait_for_failure())
                    .await
                    .expect("monitor should use the configured timeout"),
                MonitorFailure::StatusRequestTimedOut {
                    actor_id: unreachable.clone(),
                    timeout_millis: 50,
                }
            );
        }
    }

    #[tokio::test]
    async fn test_monitor_uses_configured_poll_interval_and_delivery_timeout() {
        let config = hyperactor_config::global::lock();
        let _poll_guard =
            config.override_key(ACTOR_MONITOR_POLL_INTERVAL, Duration::from_millis(10));
        let _delivery_guard =
            config.override_key(ACTOR_MONITOR_DELIVERY_TIMEOUT, Duration::from_millis(50));
        let _reordering_guard =
            config.override_key(config::ENABLE_DEST_ACTOR_REORDERING_BUFFER, true);

        // Poll interval: a live actor monitored through the public spawns
        // reports alive.
        let proc = Proc::isolated();
        let client = proc.client("client");
        let handle = proc.spawn(DeliveryTestActor);
        let target = handle.actor_addr().clone();
        let actor_ref: ActorRef<DeliveryTestActor> = handle.bind();
        let monitor = ActorMonitor::spawn_persistent(&client, target.clone());
        let _ = wait_for_alive(&monitor).await;

        // Delivery timeout: a stalled actor monitored through
        // `MonitorableEndpoint::monitor` reports the configured timeout.
        let _ = client
            .sequencer()
            .assign_seq(&target.port_addr(Port::handler::<DeliveryTestMsg>()));
        let delivery_monitor = actor_ref.monitor(&client);
        handle.post(&client, DeliveryTestMsg);
        assert_eq!(
            time::timeout(Duration::from_secs(5), delivery_monitor.wait_for_failure())
                .await
                .expect("monitor should use the configured delivery timeout"),
            MonitorFailure::DeliveryProgressStalled {
                actor_id: target,
                from: context::Mailbox::mailbox(&client).actor_addr().clone(),
                largest_sent: 2,
                largest_dequeueable: 0,
                timeout: Duration::from_millis(50),
            }
        );
    }

    #[tokio::test]
    async fn test_monitor_actor_ignores_tick_while_poll_is_pending() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            unreachable,
            Duration::ZERO,
            Duration::from_millis(10),
            Duration::from_secs(5),
            None,
            true,
        );

        time::sleep(Duration::from_millis(20)).await;
        let (reply, reply_rx) = client.open_once_port();
        let handle = &monitor
            .inner
            .as_ref()
            .expect("monitor inner should be present")
            .handle;
        handle.post(&client, MonitorTick);
        handle.post(
            &client,
            MonitorProbe {
                reply: reply.bind(),
            },
        );

        time::timeout(Duration::from_millis(100), reply_rx.recv())
            .await
            .expect("monitor actor should ignore a tick while polling")
            .expect("probe reply should arrive");
    }

    #[tokio::test]
    async fn test_monitor_poll_actor_remains_responsive_and_stops_while_request_is_pending() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let unreachable =
            crate::ProcAddr::instance(crate::channel::ChannelAddr::Local(1234), "gone")
                .actor_addr("actor");
        let monitor = ActorMonitor::spawn_with_timings(
            &client,
            unreachable.clone(),
            Duration::from_secs(60),
            Duration::from_millis(10),
            Duration::from_secs(5),
            None,
            true,
        );
        let poll = proc.spawn(MonitorPollActor {
            target: unreachable,
            request_timeout: Duration::from_secs(5),
            monitor: monitor
                .inner
                .as_ref()
                .expect("monitor inner should be present")
                .handle
                .clone(),
            state: MonitorPollState::Start { delivery: None },
        });

        time::sleep(Duration::from_millis(20)).await;
        let (reply, reply_rx) = client.open_once_port();
        poll.post(
            &client,
            MonitorProbe {
                reply: reply.bind(),
            },
        );
        time::timeout(Duration::from_millis(100), reply_rx.recv())
            .await
            .expect("monitor poll actor should remain responsive")
            .expect("probe reply should arrive");

        poll.stop("test complete").unwrap();
        time::timeout(Duration::from_millis(100), poll)
            .await
            .expect("monitor poll actor should stop with a pending request");
    }

    // The owner of a supervised monitor dies when it declines the monitor's
    // failure, and dropping the owner cancels the monitor. The owner's own
    // failure must still reach its parent, so it must not carry the monitor's
    // local fence. The parent is busy while the owner dies, so the event is
    // still queued when the owner is dropped.
    #[tokio::test]
    async fn test_declined_monitor_failure_reaches_owner_parent() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = proc.spawn(TestActor);
        let target_id = target.actor_addr().clone();
        let (events, mut event_rx) = client.open_port();
        let parent = proc.spawn(RecordingParent {
            events: events.bind(),
        });
        let (ready, ready_rx) = client.open_once_port();
        let owner = proc.spawn_child(
            parent.cell().clone(),
            DecliningSupervisorActor {
                target: target_id.clone(),
                ready: Some(ready.bind()),
                supervisor: None,
            },
        );
        let owner_id = owner.actor_addr().clone();
        ready_rx.recv().await.unwrap();

        parent.post(&client, Pause(Duration::from_secs(1)));
        target.drain_and_stop("done").unwrap();

        let event = time::timeout(Duration::from_secs(10), event_rx.recv())
            .await
            .expect("the owner's failure should reach its parent")
            .unwrap();
        assert_eq!(event.actor_id, owner_id);
        let ActorStatus::Failed(ActorErrorKind::SyntheticSupervision(synthetic)) =
            &event.caused_by().actor_status
        else {
            panic!(
                "expected a synthetic supervision root cause, got {:?}",
                event.caused_by().actor_status
            );
        };
        assert_eq!(synthetic.subject, target_id);
        parent.drain_and_stop("test complete").unwrap();
    }

    #[tokio::test]
    async fn test_supervised_monitor_reports_synthetic_supervision() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = proc.spawn(TestActor);
        let target_id = target.actor_addr().clone();
        let (ready, ready_rx) = client.open_once_port();
        let (events, mut event_rx) = client.open_port();
        let supervisor = proc.spawn(SupervisorActor {
            target: target_id.clone(),
            ready: Some(ready.bind()),
            events: events.bind(),
            supervisor: None,
        });

        let monitor_id = ready_rx.recv().await.unwrap();
        target.drain_and_stop("done").unwrap();

        let event = event_rx.recv().await.unwrap();
        assert_eq!(event.actor_id, monitor_id);
        let ActorStatus::Failed(ActorErrorKind::SyntheticSupervision(synthetic)) =
            event.actor_status
        else {
            panic!("expected synthetic supervision event");
        };
        assert_eq!(synthetic.subject, target_id);
        assert!(matches!(
            *synthetic.failure,
            MonitorFailure::ActorStopped {
                status: ActorStatus::Stopped(_),
                ..
            }
        ));
        supervisor.drain_and_stop("test complete").unwrap();
    }

    #[tokio::test]
    async fn test_failed_monitor_reports_synthetic_supervision_after_conversion() {
        let config = hyperactor_config::global::lock();
        let _config_guard = config.override_key(
            crate::config::PENDING_ACTOR_DELIVERY_TIMEOUT,
            Duration::ZERO,
        );
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target_id = proc.proc_addr().actor_addr("missing");
        let (ready, ready_rx) = client.open_once_port();
        let (events, mut event_rx) = client.open_port();
        let supervisor = proc.spawn(ConvertFailedMonitorActor {
            target: target_id.clone(),
            ready: Some(ready.bind()),
            events: events.bind(),
            supervisor: None,
        });

        let monitor_id = ready_rx.recv().await.unwrap();

        let event = event_rx.recv().await.unwrap();
        assert_eq!(event.actor_id, monitor_id);
        let ActorStatus::Failed(ActorErrorKind::SyntheticSupervision(synthetic)) =
            event.actor_status
        else {
            panic!("expected synthetic supervision event");
        };
        assert_eq!(synthetic.subject, target_id);
        assert!(matches!(
            *synthetic.failure,
            MonitorFailure::ActorGone { .. }
        ));
        supervisor.drain_and_stop("test complete").unwrap();
    }

    #[tokio::test]
    async fn test_dropping_supervisor_disables_synthetic_supervision() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = proc.spawn(TestActor);
        let (ready, ready_rx) = client.open_once_port();
        let (events, mut event_rx) = client.open_port();
        let supervisor = proc.spawn(DropSupervisorActor {
            target: target.actor_addr().clone(),
            ready: Some(ready.bind()),
            events: events.bind(),
        });

        let monitor_id = ready_rx.recv().await.unwrap();

        let stop_event = event_rx.recv().await.unwrap();
        assert_eq!(stop_event.actor_id, monitor_id);
        assert!(matches!(stop_event.actor_status, ActorStatus::Stopped(_)));

        target.drain_and_stop("done").unwrap();

        assert!(
            time::timeout(Duration::from_millis(200), event_rx.recv())
                .await
                .is_err()
        );
        supervisor.drain_and_stop("test complete").unwrap();
    }

    #[tokio::test]
    async fn test_dropping_supervisor_drops_queued_synthetic_supervision() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let target = proc.spawn(TestActor);
        let (ready, ready_rx) = client.open_once_port();
        let (events, mut event_rx) = client.open_port();
        let supervisor = proc.spawn(DropQueuedSupervisorActor {
            target,
            ready: Some(ready.bind()),
            events: events.bind(),
        });

        ready_rx.recv().await.unwrap();

        assert!(
            time::timeout(Duration::from_millis(200), event_rx.recv())
                .await
                .is_err()
        );
        supervisor.drain_and_stop("test complete").unwrap();
    }
}
