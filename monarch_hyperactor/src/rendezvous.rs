/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The ownership guard for rendezvous actors.
//!
//! A rendezvous runs as a child of the actor that owns it. The guard creates
//! that child only while the owner still accepts children, so the owner's
//! shutdown always stops it.
//!
//! ## Token-join invariants (TJ-*)
//!
//! - **TJ-4 (opener owns its rendezvous).** Opening neither changes mesh
//!   ownership nor permits the rendezvous to outlive the actor that opened it.

use hyperactor::Actor;
use hyperactor::Instance;
use hyperactor::actor::ActorStatus;

/// Whether an actor with this status may still gain a child.
pub(crate) fn accepts_children(status: &ActorStatus) -> bool {
    !matches!(status, ActorStatus::Stopping(_)) && !status.is_terminal()
}

/// Create a child of `owner` with `create`, but only while `owner` accepts
/// children. `owner` is the actor that will own the rendezvous, not
/// necessarily an actor in the mesh it offers.
///
/// Reject publication if the owner is stopping or has ended. Otherwise,
/// hold its status read lock until the new child is linked to it. This
/// prevents the owner from stopping between the check and child creation,
/// which could leave the token running after its owner has stopped.
///
/// `before_create` lets tests request a stop inside that protected interval.
/// Production callers pass a no-op.
pub(crate) fn with_owner_accepting_children<A, T>(
    owner: &Instance<A>,
    before_create: impl FnOnce(),
    create: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T>
where
    A: Actor,
{
    let status_receiver = owner.status();
    // Read the current status and hold its read lock until this function returns.
    let status_guard = status_receiver.borrow();
    // TJ-4 (PYTK-4): hold this status guard until the rendezvous is linked as a child.
    anyhow::ensure!(
        accepts_children(&status_guard),
        "the token owner {} is {}",
        owner.self_addr(),
        *status_guard
    );
    // Tests can request a competing stop here, while we still hold the lock.
    before_create();
    create()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stopping_and_stopped_owners_accept_no_children() {
        // TJ-4: see this module's opener-ownership invariant.
        assert!(accepts_children(&ActorStatus::Idle));
        assert!(accepts_children(&ActorStatus::Client));
        assert!(!accepts_children(&ActorStatus::stopping()));
        assert!(!accepts_children(&ActorStatus::zombie("test")));
        assert!(!accepts_children(&ActorStatus::Stopped("done".into())));
        assert!(!accepts_children(&ActorStatus::generic_failure("failed")));
    }
}
