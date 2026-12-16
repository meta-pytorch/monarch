# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""The actor that sends the training client's messages to role meshes.

A message to an actor that has failed or stopped comes back to its sender as a
delivery failure. An actor can handle it in ``_handle_invalid_reference`` or
``_handle_undeliverable_message``. The root client cannot: Monarch turns its
delivery failures into an unhandled fault, which ends the client process.

During recovery this race is normal. While the client replaces one role,
another role can fail; its fault waits in the client's queue, and the next
topology broadcast still goes to the failed mesh. So the client spawns one
``ClientMessengerActor`` in its own process and sends every role message
through it. The messenger sends only to role meshes, and supervision reports
the failure of each role mesh to the client, which owns it and replaces it.
So the messenger can drop its delivery failures. An invalid reference for
another reason, such as a malformed address, still fails the messenger, and
then the client.
"""

from __future__ import annotations

import logging
from typing import Generic, TYPE_CHECKING, TypeVar

from monarch.actor import Actor, concurrent_endpoint, endpoint, Port

from ..monarch_private import SupervisionError, UndeliverableMessageEnvelope
from .mesh_rebind import is_dead_destination, MeshRole, TrainingMeshes

if TYPE_CHECKING:
    from .learner import LearnerActor
    from .replay_buffer import ReplayActor
    from .self_play import SelfPlayWorkerActor

StateT = TypeVar("StateT")

logger: logging.Logger = logging.getLogger(__name__)


class ClientMessengerActor(Actor, Generic[StateT]):
    """Send topology, start, and shutdown messages to role meshes for the client.

    The client calls ``install`` for each new topology, and only then calls
    ``train`` or ``shutdown`` for a mesh of it. Messages from one sender arrive
    in send order, so each role receives its topology before its start message.
    """

    @endpoint
    async def install(
        self, meshes: TrainingMeshes[StateT], start: frozenset[MeshRole]
    ) -> None:
        """Send meshes to the learner and self-play actors, then start roles in start.

        Self-play in start begins to stream games. The learner in start begins
        only when the client calls ``train``; replay needs no start message.
        """

        meshes.learner.mesh.rebind_meshes.broadcast(meshes)
        meshes.self_play.mesh.rebind_meshes.broadcast(meshes)

        if MeshRole.SELF_PLAY in start:
            meshes.self_play.mesh.stream_games.broadcast()

    @concurrent_endpoint(explicit_response_port=True)
    async def train(self, port: Port[None], learner: LearnerActor[StateT]) -> None:
        """Run training on rank zero of an installed learner mesh; reply when done.

        A training error goes to the client in the reply. The client cancels
        this call when it replaces the learner, so the reply is discarded if
        the client no longer waits for it.
        """

        port.return_undeliverable = False

        try:
            await learner.slice(learner=0).train_and_publish.call_one()
        except Exception as error:
            port.exception(error)

            return

        port.send(None)

    @concurrent_endpoint(explicit_response_port=True)
    async def shutdown(
        self, port: Port[bool], mesh: ReplayActor | SelfPlayWorkerActor[StateT]
    ) -> None:
        """Drain an installed replay or self-play mesh; reply False if it failed meanwhile.

        Self-play stops generating games and delivers them; replay finishes
        its page writes. Other errors go to the client in the reply. The
        reply is discarded if the client stopped waiting.
        """

        port.return_undeliverable = False

        try:
            await mesh.shutdown_loop.call()
        except SupervisionError:
            port.send(False)

            return
        except Exception as error:
            port.exception(error)

            return

        port.send(True)

    def _handle_invalid_reference(self, message: UndeliverableMessageEnvelope) -> bool:
        """Drop a message to a role actor that failed or stopped."""

        if not is_dead_destination(message):
            return False

        _log_dropped(message)

        return True

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        """Drop a message that a role process cannot receive, for example after a crash."""

        _log_dropped(message)

        return True


def _log_dropped(message: UndeliverableMessageEnvelope) -> None:
    """Log the destination and reason of a dropped role message."""

    logger.info(
        "dropped message to a failed role "
        f"destination={message.dest().actor_id.actor_name} "
        f"error={message.error_msg()}"
    )
