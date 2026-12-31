/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Message-based link implementation.
//!
//! The link has two actors. `KeepaliveWorker` runs on the worker side and owns
//! the outbound keepalive stream. `KeepaliveSupervisor` runs on the supervisor
//! side and acknowledges each keepalive. The worker sends [`Keepalive`] with a
//! reply port for the worker's [`KeepaliveAck`] handler. The supervisor answers
//! with [`KeepaliveAck`] on that reply port. Either side may fail the link: the
//! worker fails if a keepalive is not acknowledged within `timeout`, and the
//! supervisor fails if no newer keepalive is delivered within `timeout`.
//!
//! Keepalives carry monotonically increasing generation numbers. A generation
//! identifies one worker-issued keepalive and the local timers derived from it.
//! We use generations instead of canceling timers: if a later generation has
//! already been observed, a delayed timer for an older generation is stale and
//! is ignored. This relies on Hyperactor's in-order delivery guarantee for
//! messages sent along a single actor-to-actor path. In particular, the
//! supervisor observes keepalives from one worker in generation order, and each
//! actor observes its own scheduled control messages in the order in which they
//! become deliverable. The generation checks make late timers harmless, while
//! ordered delivery preserves the meaning of "no newer generation arrived before
//! this deadline."
//!
//! The worker uses two internal self messages. `SendKeepalive` advances the
//! stream after `interval` if its generation is still current. `AckDeadline`
//! checks whether the corresponding generation was acknowledged. The supervisor
//! uses `Deadline` to check whether a newer generation arrived.
//!
//! Each side splits its `timeout` into a deadline, three quarters of it, and a
//! grace period. An expired deadline fails the link only if the grace period,
//! which starts when the actor handles the deadline, also passes without
//! progress. A side that was itself stalled past its deadline, for example
//! because its process was suspended, thus handles the messages that queued
//! during the stall before it can fail the link: its own stall does not count
//! against its peer.

use std::time::Duration;

use async_trait::async_trait;
use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::ActorEnvironment;
use hyperactor::ActorHandle;
use hyperactor::Context;
use hyperactor::Endpoint as _;
use hyperactor::HandleClient;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor::OncePortRef;
use hyperactor::PortRef;
use hyperactor::RefClient;
use hyperactor::RemoteSpawn;
use hyperactor::StatusMessage;
use hyperactor::Uid;
use hyperactor::actor::ActorErrorKind;
use hyperactor::actor::ActorStatus;
use hyperactor::context;
use hyperactor::context::Actor as _;
use hyperactor::context::Mailbox as _;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor::supervision::SupervisionObservation;
use hyperactor::supervision::SupervisionTarget;
use serde::Deserialize;
use serde::Serialize;
use typeuri::Named;

use crate::LinkSpec;

const LINK_LOST_STATUS_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(crate) struct KeepaliveSupervision {
    pub target: SupervisionTarget,
}

/// Split a failure-detection `timeout` into a deadline and a grace period that
/// together span it. On a link whose interval is at most half its timeout, a
/// newer keepalive supersedes each supervisor deadline before it expires.
fn detection_phases(timeout: Duration) -> (Duration, Duration) {
    let grace = timeout / 4;
    (timeout - grace, grace)
}

/// Keepalive timing parameters.
#[derive(Clone, Debug, Serialize, Deserialize, Named, PartialEq, Eq)]
pub struct KeepaliveParams {
    /// Duration between keepalive messages sent by the worker side.
    pub interval: Duration,
    /// Maximum duration to wait for keepalive delivery and acknowledgment.
    ///
    /// The worker side waits this long for each acknowledgment, and the
    /// supervisor side uses this as the maximum accepted gap between
    /// keepalives.
    pub timeout: Duration,
}
wirevalue::register_type!(KeepaliveParams);

impl KeepaliveParams {
    /// Create keepalive timing parameters.
    ///
    /// The worker sends keepalives every `interval`. Each keepalive must be
    /// acknowledged within `timeout`, and the supervisor side also uses
    /// `timeout` as the maximum accepted gap between keepalives.
    pub fn new(interval: Duration, timeout: Duration) -> Self {
        Self { interval, timeout }
    }
}

/// Keepalive link configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeepaliveLink {
    params: KeepaliveParams,
    supervisor_timeout: Duration,
}

impl Default for KeepaliveLink {
    /// A 30-second keepalive interval and 60-second timeout.
    fn default() -> Self {
        let timeout = Duration::from_secs(60);
        Self::new(timeout / 2, timeout)
    }
}

impl KeepaliveLink {
    /// Create a keepalive link configuration.
    ///
    /// The worker sends keepalives every `interval`. Each keepalive must be
    /// acknowledged within `timeout`, and the supervisor side also uses
    /// `timeout` as the maximum accepted gap between keepalives.
    pub fn new(interval: Duration, timeout: Duration) -> Self {
        Self {
            params: KeepaliveParams::new(interval, timeout),
            supervisor_timeout: timeout,
        }
    }

    /// Create a keepalive link configuration from timing parameters.
    pub fn from_params(params: KeepaliveParams) -> Self {
        let supervisor_timeout = params.timeout;
        Self {
            params,
            supervisor_timeout,
        }
    }

    /// Set the supervisor's failure-detection timeout independently of the
    /// worker's acknowledgment timeout and orphan-cleanup policy.
    pub fn with_supervisor_timeout(mut self, timeout: Duration) -> Self {
        self.supervisor_timeout = timeout;
        self
    }

    /// The supervisor's failure-detection timeout. A worker that has not sent
    /// its first keepalive by then fails the supervisor.
    pub fn supervisor_timeout(&self) -> Duration {
        self.supervisor_timeout
    }

    /// Spawn the supervisor side and return the worker-side link spec.
    pub fn spawn_supervisor<C: context::Actor>(
        self,
        this: &C,
    ) -> anyhow::Result<(ActorHandle<KeepaliveSupervisor>, LinkSpec)> {
        self.spawn_supervisor_uid(this, Uid::anonymous())
    }

    /// Spawn the supervisor side and return the worker-side link spec,
    /// used to instantiate the worker side of the link.
    ///
    /// The passed uid determines the uid of the worker side implementation
    /// actor; it is specified by the supervisor to enable efficient group-style
    /// supervision.
    pub fn spawn_supervisor_uid<C: context::Actor>(
        self,
        this: &C,
        uid: Uid,
    ) -> anyhow::Result<(ActorHandle<KeepaliveSupervisor>, LinkSpec)> {
        let params = self.params;
        let supervisor =
            this.instance()
                .spawn(KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(
                    self.supervisor_timeout,
                )));
        let worker = KeepaliveWorkerParams::new(supervisor.port::<Keepalive>().bind(), params)
            .link_spec_uid(uid)?;
        Ok((supervisor, worker))
    }
}

/// Parameters for [`KeepaliveWorker`].
#[derive(Clone, Debug, Serialize, Deserialize, Named, PartialEq, Eq)]
pub struct KeepaliveWorkerParams {
    /// Supervisor-side keepalive handler port.
    pub supervisor: PortRef<Keepalive>,
    /// Keepalive timing parameters.
    pub keepalive: KeepaliveParams,
}
wirevalue::register_type!(KeepaliveWorkerParams);

impl KeepaliveWorkerParams {
    /// Create keepalive worker parameters.
    pub fn new(supervisor: PortRef<Keepalive>, keepalive: KeepaliveParams) -> Self {
        Self {
            supervisor,
            keepalive,
        }
    }

    /// Create a worker-side link spec for a keepalive worker actor with a fresh uid.
    pub fn link_spec(self) -> anyhow::Result<LinkSpec> {
        self.link_spec_uid(Uid::anonymous())
    }

    /// Create a worker-side link spec for a keepalive worker actor with an explicit uid.
    pub fn link_spec_uid(self, uid: Uid) -> anyhow::Result<LinkSpec> {
        let params = bincode::serde::encode_to_vec(self, bincode::config::legacy())?;
        Ok(LinkSpec::for_actor_uid::<KeepaliveWorker>(uid, params))
    }
}

/// Parameters for [`KeepaliveSupervisor`].
#[derive(Clone, Debug, Serialize, Deserialize, Named, PartialEq, Eq)]
pub struct KeepaliveSupervisorParams {
    /// Maximum duration between accepted keepalive messages.
    pub timeout: Duration,
}
wirevalue::register_type!(KeepaliveSupervisorParams);

impl KeepaliveSupervisorParams {
    /// Create keepalive supervisor parameters.
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

/// Keepalive request sent to a [`KeepaliveSupervisor`].
#[derive(
    Clone,
    Debug,
    Serialize,
    Deserialize,
    Named,
    Handler,
    HandleClient,
    RefClient
)]
pub struct Keepalive {
    /// Worker-issued keepalive generation.
    pub generation: u64,
    /// Reply port that receives the keepalive acknowledgment.
    pub reply: OncePortRef<KeepaliveAck>,
}
wirevalue::register_type!(Keepalive);

/// Acknowledgment for an accepted keepalive.
#[derive(Clone, Debug, Serialize, Deserialize, Named, PartialEq, Eq)]
pub struct KeepaliveAck {
    /// Generation accepted by the link actor.
    pub generation: u64,
}
wirevalue::register_type!(KeepaliveAck);

/// Supervisor-side deadline for receiving a newer keepalive.
///
/// `generation` is the supervisor's current generation when the deadline is
/// scheduled. If the supervisor still has the same current generation when this
/// message is handled, no newer keepalive arrived before the deadline: the
/// supervisor starts the grace period, or, if `grace` is set, fails the link.
/// If the current generation is larger, this message is stale.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
struct Deadline {
    generation: u64,
    grace: bool,
}
wirevalue::register_type!(Deadline);

/// Worker-side timer for sending the next keepalive.
///
/// `generation` is the keepalive generation that scheduled this timer. The
/// worker sends the next keepalive only if this generation is still current. If
/// the worker has already advanced, this message is stale.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
struct SendKeepalive {
    generation: u64,
}
wirevalue::register_type!(SendKeepalive);

/// Worker-side deadline for receiving a keepalive acknowledgment.
///
/// `generation` is the keepalive generation that scheduled this deadline. If
/// the worker has not recorded an acknowledgment for this generation, or any
/// later generation, when the message is handled, the worker starts the grace
/// period, or, if `grace` is set, fails the link. If the acknowledged
/// generation is equal or larger, this deadline is satisfied.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
struct AckDeadline {
    generation: u64,
    grace: bool,
}
wirevalue::register_type!(AckDeadline);

/// Worker-side keepalive link actor.
///
/// `KeepaliveWorker` owns the generation sequence and handles supervisor
/// [`KeepaliveAck`] messages directly. On startup, the worker sends generation
/// 1 and schedules `SendKeepalive` and `AckDeadline` for that generation.
/// Each live `SendKeepalive` advances to the next generation, sends a new
/// [`Keepalive`], and schedules the next pair of timers. Each [`KeepaliveAck`]
/// records progress. An `AckDeadline` and its grace period together prove
/// that the matching generation failed to receive an acknowledgment before
/// `timeout`, unless a same-or-newer acknowledgment has been recorded.
#[derive(Debug)]
#[hyperactor::export]
pub struct KeepaliveWorker {
    supervisor: PortRef<Keepalive>,
    interval: Duration,
    deadline: Duration,
    grace: Duration,
    generation: u64,
    acked_generation: u64,
}

#[async_trait]
impl Actor for KeepaliveWorker {
    fn supervision_is_transparent(&self) -> bool {
        true
    }

    async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.set_system();
        self.send_keepalive(this)
    }
}

#[async_trait]
impl RemoteSpawn for KeepaliveWorker {
    type Params = KeepaliveWorkerParams;

    async fn new(
        params: KeepaliveWorkerParams,
        _environment: &ActorEnvironment,
    ) -> anyhow::Result<Self> {
        let (deadline, grace) = detection_phases(params.keepalive.timeout);
        Ok(Self {
            supervisor: params.supervisor,
            interval: params.keepalive.interval,
            deadline,
            grace,
            generation: 0,
            acked_generation: 0,
        })
    }
}

#[async_trait]
impl Handler<SendKeepalive> for KeepaliveWorker {
    async fn handle(&mut self, cx: &Context<Self>, message: SendKeepalive) -> anyhow::Result<()> {
        if message.generation == self.generation {
            self.send_keepalive(cx)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<KeepaliveAck> for KeepaliveWorker {
    async fn handle(&mut self, _cx: &Context<Self>, ack: KeepaliveAck) -> anyhow::Result<()> {
        self.acked_generation = self.acked_generation.max(ack.generation);
        Ok(())
    }
}

#[async_trait]
impl Handler<AckDeadline> for KeepaliveWorker {
    async fn handle(&mut self, cx: &Context<Self>, message: AckDeadline) -> anyhow::Result<()> {
        if self.acked_generation >= message.generation {
            return Ok(());
        }
        if !message.grace {
            cx.post_after(
                cx,
                AckDeadline {
                    generation: message.generation,
                    grace: true,
                },
                self.grace,
            );
            return Ok(());
        }
        cx.kill("keepalive acknowledgment missed")?;
        Ok(())
    }
}

impl KeepaliveWorker {
    fn send_keepalive(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        self.generation += 1;
        let generation = self.generation;
        let mut reply = this.port::<KeepaliveAck>().bind().into_once();
        // The worker can stop before an in-flight keepalive is acknowledged.
        reply.return_undeliverable(false);
        (&self.supervisor).post(this, Keepalive { generation, reply });

        this.post_after(this, SendKeepalive { generation }, self.interval);
        this.post_after(
            this,
            AckDeadline {
                generation,
                grace: false,
            },
            self.deadline,
        );
        Ok(())
    }
}

/// Supervisor-side keepalive link actor.
///
/// `KeepaliveSupervisor` records the maximum keepalive generation it has
/// accepted and acknowledges every [`Keepalive`] with the same generation. Each
/// accepted keepalive schedules a `Deadline` for the current generation. A
/// deadline is active only while its generation remains current; if a newer
/// keepalive has arrived, the deadline is stale.
#[derive(Debug)]
pub struct KeepaliveSupervisor {
    deadline: Duration,
    grace: Duration,
    generation: u64,
    supervision: Option<KeepaliveSupervision>,
    stop_cause: Option<Box<ActorSupervisionEvent>>,
    observation: Option<SupervisionObservation>,
}

#[async_trait]
impl Actor for KeepaliveSupervisor {
    fn supervision_is_transparent(&self) -> bool {
        true
    }

    fn supervision_stop_cause(&self) -> Option<Box<ActorSupervisionEvent>> {
        self.stop_cause.clone()
    }

    fn supervision_observation(&self) -> Option<SupervisionObservation> {
        self.observation.clone()
    }

    async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.set_system();
        self.schedule_deadline(this)
    }
}

#[async_trait]
impl Handler<Keepalive> for KeepaliveSupervisor {
    async fn handle(&mut self, cx: &Context<Self>, message: Keepalive) -> anyhow::Result<()> {
        self.generation = self.generation.max(message.generation);
        message.reply.post(
            cx,
            KeepaliveAck {
                generation: message.generation,
            },
        );
        self.schedule_deadline(cx)
    }
}

#[async_trait]
impl Handler<KeepaliveSupervision> for KeepaliveSupervisor {
    async fn handle(
        &mut self,
        _cx: &Context<Self>,
        message: KeepaliveSupervision,
    ) -> anyhow::Result<()> {
        self.supervision = Some(message);
        Ok(())
    }
}

#[async_trait]
impl Handler<Deadline> for KeepaliveSupervisor {
    async fn handle(&mut self, cx: &Context<Self>, message: Deadline) -> anyhow::Result<()> {
        // A deadline is scheduled for the generation that was current at the
        // time. Equality means no newer keepalive arrived before the deadline.
        // A smaller deadline generation is stale. A larger deadline generation
        // cannot be produced by this actor before it observes that generation.
        if message.generation != self.generation {
            return Ok(());
        }
        if !message.grace {
            cx.post_after(
                cx,
                Deadline {
                    generation: message.generation,
                    grace: true,
                },
                self.grace,
            );
            return Ok(());
        }
        let reason = format!("keepalive missed for generation {}", message.generation);
        let Some(target) = self.supervision.as_ref().map(|s| s.target.clone()) else {
            cx.kill(&reason)?;
            return Ok(());
        };
        match self.terminal_status(cx.instance(), &target.actor_id).await {
            Some(status @ ActorStatus::Stopped(_)) => {
                let ActorStatus::Stopped(stop_reason) = &status else {
                    unreachable!("matched a stopped status above");
                };
                let stop_reason = stop_reason.clone();
                self.stop_cause = Some(Box::new(ActorSupervisionEvent::new(
                    target.actor_id.clone(),
                    target.display_name.clone(),
                    status,
                    None,
                )));
                cx.exit(&stop_reason)?;
                Ok(())
            }
            Some(status) => Err(ActorErrorKind::UnhandledSupervisionEvent(Box::new(
                ActorSupervisionEvent::new(
                    target.actor_id.clone(),
                    target.display_name.clone(),
                    status,
                    None,
                ),
            ))
            .into()),
            None => {
                self.observation = Some(SupervisionObservation::LinkLost(target));
                cx.kill(&reason)?;
                Ok(())
            }
        }
    }
}

impl KeepaliveSupervisor {
    /// Create a supervisor-side keepalive actor.
    pub fn new(params: KeepaliveSupervisorParams) -> Self {
        let (deadline, grace) = detection_phases(params.timeout);
        Self {
            deadline,
            grace,
            generation: 0,
            supervision: None,
            stop_cause: None,
            observation: None,
        }
    }

    async fn terminal_status(
        &self,
        this: &Instance<Self>,
        target: &ActorAddr,
    ) -> Option<ActorStatus> {
        let (reply, receiver) = this.mailbox().open_once_port::<Option<ActorStatus>>();
        let mut reply_ref = reply.bind();
        reply_ref.return_undeliverable(false);
        let mut status_port = target.status_port();
        status_port.return_undeliverable(false);
        status_port.post(
            this,
            StatusMessage::GetStatus {
                reply: reply_ref,
                delivery: None,
            },
        );
        match tokio::time::timeout(LINK_LOST_STATUS_QUERY_TIMEOUT, receiver.recv()).await {
            Ok(Ok(status)) => status.filter(|status| status.is_terminal()),
            _ => None,
        }
    }

    fn schedule_deadline(&self, this: &Instance<Self>) -> anyhow::Result<()> {
        this.post_after(
            this,
            Deadline {
                generation: self.generation,
                grace: false,
            },
            self.deadline,
        );
        Ok(())
    }
}

hyperactor::register_spawnable!(KeepaliveWorker);

#[cfg(test)]
mod tests {
    use hyperactor::Actor;
    use hyperactor::PortReceiver;
    use hyperactor::PortRef;
    use hyperactor::Proc;
    use hyperactor::actor::AbortReason;
    use hyperactor::actor::ActorErrorKind;
    use hyperactor::actor::ActorStatus;
    use hyperactor::supervision::ActorSupervisionEvent;

    use super::*;

    #[derive(Debug)]
    enum ParentSpawn {
        Link(LinkSpec),
        Supervisor(KeepaliveSupervisor),
        ExposedSupervisor(
            KeepaliveSupervisor,
            tokio::sync::oneshot::Sender<ActorHandle<KeepaliveSupervisor>>,
        ),
    }

    #[derive(Debug)]
    struct ParentActor {
        spawn: Option<ParentSpawn>,
        events: PortRef<ActorSupervisionEvent>,
    }

    #[async_trait]
    impl Actor for ParentActor {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            match self.spawn.take().unwrap() {
                ParentSpawn::Link(link) => {
                    link.spawn_worker(this).await?;
                }
                ParentSpawn::Supervisor(supervisor) => {
                    this.spawn(supervisor);
                }
                ParentSpawn::ExposedSupervisor(supervisor, handle) => {
                    handle.send(this.spawn(supervisor)).unwrap();
                }
            }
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

    #[derive(Debug)]
    #[hyperactor::export(Keepalive)]
    struct SilentSupervisor;

    #[async_trait]
    impl Actor for SilentSupervisor {}

    #[async_trait]
    impl Handler<Keepalive> for SilentSupervisor {
        async fn handle(&mut self, _cx: &Context<Self>, _message: Keepalive) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_default_keepalive_interval_leaves_delivery_margin() {
        let link = KeepaliveLink::default();
        let shortest_timeout = link.params.timeout.min(link.supervisor_timeout);
        assert!(link.params.interval > Duration::ZERO);
        assert!(
            link.params.interval <= shortest_timeout / 2,
            "default keepalive interval must leave at least one interval of delivery margin"
        );
        let (deadline, _) = detection_phases(link.supervisor_timeout);
        assert!(link.params.interval < deadline);
    }

    #[tokio::test]
    async fn test_keepalive_supervisor_replies_to_keepalive() {
        let proc = Proc::isolated();
        let parent = proc.client("parent");
        let supervisor = parent.spawn(KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(
            Duration::from_secs(60),
        )));
        let (reply, ack_rx) = parent.open_once_port::<KeepaliveAck>();

        supervisor.post(
            &parent,
            Keepalive {
                generation: 41,
                reply: reply.bind(),
            },
        );

        let ack = ack_rx.recv().await.unwrap();
        assert_eq!(ack.generation, 41);

        supervisor.stop("test").unwrap();
        supervisor.await;
    }

    #[tokio::test]
    async fn test_keepalive_supervisor_failure_propagates_to_parent() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (events, mut event_rx) = client.open_port::<ActorSupervisionEvent>();
        let supervisor =
            KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(Duration::from_millis(10)));
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::Supervisor(supervisor)),
            events: events.bind(),
        });

        let event = event_rx.recv().await.unwrap();

        assert!(matches!(
            event.actor_status.error(),
            Some(ActorErrorKind::Aborted(AbortReason::Message(reason)))
                if reason == "keepalive missed for generation 0"
        ));
        assert!(!event.actor_id.is_root());

        parent.stop("test").unwrap();
        parent.await;
    }

    #[tokio::test]
    async fn test_keepalive_timeout_reports_one_child_outcome() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let child = client.spawn(SilentSupervisor);
        let child_addr = child.actor_addr().clone();
        child.stop("child stopped").unwrap();
        let child_status = child.await;

        let (events, mut events_rx) = client.open_port::<ActorSupervisionEvent>();
        let (handle_tx, handle_rx) = tokio::sync::oneshot::channel();
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::ExposedSupervisor(
                KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(Duration::from_millis(10))),
                handle_tx,
            )),
            events: events.bind(),
        });
        let supervisor = handle_rx.await.unwrap();
        let supervisor_addr = supervisor.actor_addr().clone();
        supervisor.post(
            &client,
            KeepaliveSupervision {
                target: SupervisionTarget {
                    actor_id: child_addr.clone(),
                    display_name: Some("child".to_string()),
                },
            },
        );
        let (reply, _ack_rx) = client.open_once_port::<KeepaliveAck>();
        supervisor.post(
            &client,
            Keepalive {
                generation: 1,
                reply: reply.bind(),
            },
        );

        let event = tokio::time::timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.actor_id, supervisor_addr);
        assert!(event.transparent);
        assert_eq!(event.actor_status, child_status);
        assert!(event.observation.is_none());
        let cause = event.cause().expect("expected the child's terminal event");
        assert_eq!(cause.actor_id, child_addr);
        assert_eq!(cause.display_name.as_deref(), Some("child"));
        assert_eq!(cause.actor_status, child_status);
        let status = tokio::time::timeout(Duration::from_secs(5), supervisor)
            .await
            .unwrap();
        assert!(matches!(status, ActorStatus::Stopped(_)), "{status}");
        assert!(
            events_rx.try_recv().unwrap().is_none(),
            "expected exactly one link outcome"
        );
        parent.stop("test").unwrap();
        parent.await;
    }

    #[tokio::test]
    async fn test_keepalive_worker_sends_keepalives() {
        let proc = Proc::isolated();
        let parent = proc.client("parent");
        let supervisor = parent.spawn(KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(
            Duration::from_secs(60),
        )));
        let worker = KeepaliveWorkerParams::new(
            supervisor.port::<Keepalive>().bind(),
            KeepaliveParams::new(Duration::from_millis(5), Duration::from_millis(50)),
        )
        .link_spec()
        .unwrap()
        .spawn_worker(&parent)
        .await
        .unwrap()
        .downcast::<KeepaliveWorker>()
        .unwrap();
        let status = worker.status();

        tokio::time::sleep(Duration::from_millis(30)).await;

        assert!(!status.borrow().is_terminal());

        worker.stop("test").unwrap();
        worker.await;
        supervisor.stop("test").unwrap();
        supervisor.await;
    }

    #[tokio::test]
    async fn test_keepalive_worker_failure_propagates_to_parent() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (events, mut event_rx) = client.open_port::<ActorSupervisionEvent>();
        let supervisor = proc.spawn(SilentSupervisor);
        let uid = Uid::anonymous();
        let link = KeepaliveWorkerParams::new(
            supervisor.port::<Keepalive>().bind(),
            KeepaliveParams::new(Duration::from_millis(100), Duration::from_millis(10)),
        )
        .link_spec_uid(uid.clone())
        .unwrap();
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::Link(link)),
            events: events.bind(),
        });

        let event = event_rx.recv().await.unwrap();

        assert_eq!(event.actor_id.uid(), &uid);
        assert!(matches!(
            event.actor_status.error(),
            Some(ActorErrorKind::Aborted(AbortReason::Message(reason)))
                if reason == "keepalive acknowledgment missed"
        ));

        parent.stop("test").unwrap();
        parent.await;
        supervisor.stop("test").unwrap();
        supervisor.await;
    }

    #[tokio::test]
    async fn test_keepalive_supervisor_detects_silent_worker_within_timeout() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (events, mut event_rx) = client.open_port::<ActorSupervisionEvent>();
        let timeout = Duration::from_millis(400);
        let start = tokio::time::Instant::now();
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::Supervisor(KeepaliveSupervisor::new(
                KeepaliveSupervisorParams::new(timeout),
            ))),
            events: events.bind(),
        });

        let event = event_rx.recv().await.unwrap();
        let elapsed = start.elapsed();

        assert!(event.actor_status.is_failed());
        assert!(elapsed >= timeout, "detected after {elapsed:?}");
        assert!(
            elapsed < timeout + Duration::from_millis(300),
            "detected after {elapsed:?}"
        );

        parent.stop("test").unwrap();
        parent.await;
    }

    fn assert_no_event(events: &mut PortReceiver<ActorSupervisionEvent>) {
        if let Some(event) = events.try_recv().unwrap() {
            panic!("link failed: {event}");
        }
    }

    // A suspended process resumes with its expired deadlines and the messages
    // that queued during the suspension both ready. Blocking the test's
    // single-threaded runtime suspends every actor in it; a message posted
    // after the actor handles its expired deadline stands in for one that
    // queued in a socket while the actor's process was stopped.
    #[tokio::test]
    async fn test_keepalive_supervisor_survives_own_stall() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (events, mut event_rx) = client.open_port::<ActorSupervisionEvent>();
        let (handle_tx, handle_rx) = tokio::sync::oneshot::channel();
        let timeout = Duration::from_secs(1);
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::ExposedSupervisor(
                KeepaliveSupervisor::new(KeepaliveSupervisorParams::new(timeout)),
                handle_tx,
            )),
            events: events.bind(),
        });
        let supervisor = handle_rx.await.unwrap();
        let keepalive = |generation| {
            let (reply, ack_rx) = client.open_once_port::<KeepaliveAck>();
            supervisor.post(
                &client,
                Keepalive {
                    generation,
                    reply: reply.bind(),
                },
            );
            ack_rx.recv()
        };
        assert_eq!(keepalive(1).await.unwrap().generation, 1);

        std::thread::sleep(timeout + Duration::from_millis(200));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_no_event(&mut event_rx);
        assert_eq!(keepalive(2).await.unwrap().generation, 2);
        tokio::time::sleep(timeout / 2).await;

        assert_no_event(&mut event_rx);
        parent.stop("test").unwrap();
        parent.await;
    }

    #[tokio::test]
    async fn test_keepalive_worker_survives_own_stall() {
        let proc = Proc::isolated();
        let client = proc.client("client");
        let (events, mut event_rx) = client.open_port::<ActorSupervisionEvent>();
        let (keepalives, mut keepalive_rx) = client.open_port::<Keepalive>();
        let timeout = Duration::from_secs(1);
        let link = KeepaliveWorkerParams::new(
            keepalives.bind(),
            KeepaliveParams::new(Duration::from_secs(60), timeout),
        )
        .link_spec()
        .unwrap();
        let parent: ActorHandle<ParentActor> = proc.spawn(ParentActor {
            spawn: Some(ParentSpawn::Link(link)),
            events: events.bind(),
        });
        let keepalive = keepalive_rx.recv().await.unwrap();

        std::thread::sleep(timeout + Duration::from_millis(200));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_no_event(&mut event_rx);
        keepalive.reply.post(
            &client,
            KeepaliveAck {
                generation: keepalive.generation,
            },
        );
        tokio::time::sleep(timeout / 2).await;

        assert_no_event(&mut event_rx);
        parent.stop("test").unwrap();
        parent.await;
    }

    #[tokio::test]
    async fn test_keepalive_link_spawn_mints_shared_worker_spec() {
        let proc = Proc::isolated();
        let parent = proc.client("parent");

        let (supervisor, worker_link) =
            KeepaliveLink::new(Duration::from_secs(60), Duration::from_secs(60))
                .spawn_supervisor(&parent)
                .unwrap();
        let mut supervisor_status = supervisor.status();
        supervisor_status
            .wait_for(|status| matches!(status, ActorStatus::Idle))
            .await
            .unwrap();
        let worker_uid = worker_link.uid().clone();
        let remote_worker = worker_link.spawn_worker(&parent).await.unwrap();

        assert_eq!(remote_worker.actor_id().uid(), &worker_uid);

        supervisor_status.changed().await.unwrap();
        supervisor_status
            .wait_for(|status| matches!(status, ActorStatus::Idle))
            .await
            .unwrap();
        remote_worker.drain_and_stop("test").unwrap();
        remote_worker.await;
        supervisor.stop("test").unwrap();
        supervisor.await;
    }
}
