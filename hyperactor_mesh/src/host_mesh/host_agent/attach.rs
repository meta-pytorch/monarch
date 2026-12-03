/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Worker attachment requests, offers, and expiry for [`HostAgent`].
//!
//! Every agent opens its rendezvous in `Actor::init`. An agent whose host
//! wasn't started for attach closes it there, and any other closes it on
//! [`ShutdownHost`](super::ShutdownHost). See **Worker attachment** and HM-5
//! in [`crate::host_mesh`] for the lifecycle.

use async_trait::async_trait;
use hyperactor::ActorAddr;
use hyperactor::ActorRef;
use hyperactor::Context;
use hyperactor::Handler;
use hyperactor::Instance;
use hyperactor_remote::rendezvous::Expire;
use hyperactor_remote::rendezvous::Offer;
use hyperactor_remote::rendezvous::Offers;
use hyperactor_remote::rendezvous::RendezvousProtocol;
use hyperactor_remote::rendezvous::RendezvousRequest;
use hyperactor_remote::rendezvous::RendezvousState;
use hyperactor_remote::rendezvous::WaitPolicy;
use typeuri::Named;

use super::HostAgent;

/// The rendezvous protocol `HostMesh::attach` uses to pair with a worker.
/// The worker offers a reference to its `HostAgent` in exchange for the
/// address of the actor calling `attach` (HM-5).
#[derive(Named)]
pub struct HostAttachProtocol;

impl RendezvousProtocol for HostAttachProtocol {
    /// The worker offers a reference to its own host agent.
    type Provides = ActorRef<HostAgent>;
    /// The address of the actor calling `HostMesh::attach`.
    type InExchangeFor = ActorAddr;

    /// All workers in an attach share one pairing deadline. Each request
    /// asks its agent to hold it for the full time left when it is sent.
    fn wait_policy() -> WaitPolicy {
        WaitPolicy::WHOLE_DEADLINE
    }
}

/// Lets the worker loop offer a reference to its `HostAgent`.
/// The handle posts the offer to the agent's mailbox.
pub type AttachOffers = Offers<HostAttachProtocol, HostAgent>;

/// Whether the agent accepts attach requests and the state it uses (HM-5).
///
/// See **Worker attachment** in [`crate::host_mesh`] for how the agent and
/// the worker loop set up the rendezvous.
pub(super) enum AttachServingState {
    /// Before `init`. The sender for the `AttachOffers` handle if the host
    /// was started for attach
    /// ([`host_for_attach`](crate::bootstrap::host_for_attach)), `None` if
    /// not.
    Starting(Option<tokio::sync::oneshot::Sender<AttachOffers>>),
    /// From `init` on. The state is closed from the start if the host
    /// wasn't started for attach, and closed when shutdown begins otherwise.
    Hosted(RendezvousState<HostAttachProtocol>),
}

impl HostAgent {
    /// Have this `HostAgent` keep its attach rendezvous open after
    /// `Actor::init` (HM-5). The agent sends the resulting `AttachOffers`
    /// handle through `offers` to
    /// [`host_for_attach`](crate::bootstrap::host_for_attach).
    pub(crate) fn offered(mut self, offers: tokio::sync::oneshot::Sender<AttachOffers>) -> Self {
        self.attach = AttachServingState::Starting(Some(offers));
        self
    }

    /// Initialize the agent's attach state in `HostAgent`'s `Actor::init`
    /// (HM-5). Hosts started for attach get an offer handle. Other hosts
    /// start with closed state so they can refuse attach requests.
    pub(super) fn initialize_attach(&mut self, this: &Instance<Self>) {
        let AttachServingState::Starting(sender) = &mut self.attach else {
            return;
        };
        // Take ownership of the one-shot sender, which `send` consumes.
        let sender = sender.take();

        // `HostAttachProtocol` sets no maximum wait. There is no queue limit,
        // and each request waits as long as its caller asked.
        let (mut state, offers) = RendezvousState::open(this.handle(), usize::MAX);
        if let Some(sender) = sender {
            // `host_for_attach` receives this handle for the worker loop.
            // If its receiver is gone, nobody serves.
            let _ = sender.send(offers);
        } else if let Err(error) = state.close(this, "host is not offered for attach") {
            // `close` marks the state closed before encoding a failure reply.
            tracing::warn!(%error, "closing the attach rendezvous failed");
        }

        // The handlers use the installed state for both matching and refusal.
        self.attach = AttachServingState::Hosted(state);
    }

    /// The agent's attach rendezvous, which `init` opens.
    pub(super) fn attach_rendezvous(&mut self) -> &mut RendezvousState<HostAttachProtocol> {
        match &mut self.attach {
            AttachServingState::Hosted(rendezvous) => rendezvous,
            // hyperactor runs `init` to completion before the agent handles
            // any message.
            AttachServingState::Starting(_) => {
                panic!("the host agent handled a message before init returned")
            }
        }
    }
}

#[async_trait]
impl Handler<RendezvousRequest> for HostAgent {
    /// Pass a client's attach request to the agent's rendezvous (HM-5). A
    /// host nobody offered has a closed rendezvous, so it refuses at once.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        request: RendezvousRequest,
    ) -> anyhow::Result<()> {
        self.attach_rendezvous().handle_request(cx, request);
        Ok(())
    }
}

#[async_trait]
impl Handler<Offer<HostAttachProtocol>> for HostAgent {
    /// Add an offer served through the host's [`AttachOffers`], as the
    /// worker loop serves them, to the agent's rendezvous.
    async fn handle(
        &mut self,
        cx: &Context<Self>,
        offer: Offer<HostAttachProtocol>,
    ) -> anyhow::Result<()> {
        if let Err(error) = self.attach_rendezvous().handle_offer(cx, offer) {
            tracing::warn!(%error, "could not encode the failure for an offer handled after close");
        }
        Ok(())
    }
}

#[async_trait]
impl Handler<Expire> for HostAgent {
    /// Expire an attach request the agent's rendezvous queued (RDV-4).
    async fn handle(&mut self, cx: &Context<Self>, expire: Expire) -> anyhow::Result<()> {
        self.attach_rendezvous().handle_expire(cx, expire);
        Ok(())
    }
}
