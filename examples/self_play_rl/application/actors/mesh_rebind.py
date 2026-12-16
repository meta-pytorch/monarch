# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Shared actor mesh rebinding for Self-Play RL training."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from enum import Enum
from typing import Any, Generic, TYPE_CHECKING, TypeVar

from monarch.actor import concurrent_endpoint

from ..monarch_private import (
    actor_mesh_names,
    SupervisionError,
    UndeliverableMessageEnvelope,
)

if TYPE_CHECKING:
    from .learner import LearnerActor
    from .replay_buffer import ReplayActor
    from .self_play import SelfPlayWorkerActor

StateT = TypeVar("StateT")
ResultT = TypeVar("ResultT")
MeshT = TypeVar("MeshT")

logger: logging.Logger = logging.getLogger(__name__)


def generation_mesh_name(prefix: str, generation: int) -> str:
    """Name one generation of a replaceable mesh, for example ``learner_g003``.

    Process meshes use the role value as prefix. Supervision reports and logs
    show these names, so one generation's meshes are easy to find.
    """

    return f"{prefix}_g{generation:03d}"


class MeshRole(str, Enum):
    """Independently replaceable training dependencies.

    Counters are independent across roles.
    """

    LEARNER = "learner"
    REPLAY = "replay"
    SELF_PLAY = "self_play"

    def __str__(self) -> str:
        """Return the role's configuration name rather than the Enum representation."""

        return self.value


@dataclass(frozen=True)
class MeshBinding(Generic[MeshT]):
    """Pair an actor mesh with its replacement generation in an immutable binding."""

    mesh: MeshT
    generation: int


@dataclass(frozen=True)
class TrainingMeshes(Generic[StateT]):
    """Immutable dependency snapshot distributed by the client training loop.

    Each actor reference belongs to its role's generation. Construction rejects
    negative generations; receivers enforce monotonic replacement when they
    apply the snapshot.
    """

    replay_shards: MeshBinding["ReplayActor"]
    learner: MeshBinding["LearnerActor[StateT]"]
    self_play: MeshBinding["SelfPlayWorkerActor[StateT]"]

    def __post_init__(self) -> None:
        """Reject snapshots with a negative generation for any replaceable role."""

        if any(self.generation(role) < 0 for role in MeshRole):
            raise ValueError("training mesh generations must be non-negative")

    def binding(self, role: MeshRole) -> MeshBinding[Any]:
        """Return the supplied role's mesh and generation."""

        return getattr(self, _ROLE_FIELDS[role])

    def generation(self, role: MeshRole) -> int:
        """Return the replacement counter paired with the supplied role's mesh."""

        return self.binding(role).generation

    def with_binding(
        self, role: MeshRole, binding: MeshBinding[Any]
    ) -> TrainingMeshes[StateT]:
        """Copy this snapshot with one role's binding replaced."""

        return replace(self, **{_ROLE_FIELDS[role]: binding})


_ROLE_FIELDS: dict[MeshRole, str] = {
    MeshRole.REPLAY: "replay_shards",
    MeshRole.LEARNER: "learner",
    MeshRole.SELF_PLAY: "self_play",
}


class GenerationGate:
    """Let tasks wait for, or race an RPC against, a newer dependency generation.

    ``current`` reads the generation that the owner installed. The owner must
    install a new generation while it holds ``condition`` and then call
    ``condition.notify_all()``. Gates for several dependencies of one actor can
    share one condition. The gate never replaces a dependency; it only waits.
    """

    def __init__(self, condition: asyncio.Condition, current: Callable[[], int]):
        """Bind the shared rebind condition and the generation reader."""

        self._condition = condition
        self._current = current

    async def wait_newer(self, *, after: int) -> int:
        """Wait until the generation is newer than ``after``, then return it.

        Return at once if a newer generation is already installed. There is no
        timeout; the caller can cancel the wait or use ``wait_newer_or_stop``.
        """

        async with self._condition:
            await self._condition.wait_for(lambda: self._current() > after)

            return self._current()

    async def wait_newer_or_stop(
        self, *, after: int, stop_event: asyncio.Event
    ) -> bool:
        """Wait for a generation newer than ``after``; return False if stop_event is set.

        A stop takes precedence when both are ready. Internal wait tasks are
        cancelled and joined before this returns or propagates cancellation.
        """

        if stop_event.is_set():
            return False

        newer_task = asyncio.create_task(self.wait_newer(after=after))
        stop_task = asyncio.create_task(stop_event.wait())

        try:
            await asyncio.wait(
                (newer_task, stop_task),
                return_when=asyncio.FIRST_COMPLETED,
            )

            if stop_event.is_set():
                return False

            await newer_task

            return True
        finally:
            for task in (newer_task, stop_task):
                if not task.done():
                    task.cancel()

            await asyncio.gather(newer_task, stop_task, return_exceptions=True)

    async def call_unless_replaced(
        self,
        call: Awaitable[ResultT],
        *,
        after: int,
        stop_event: asyncio.Event | None = None,
    ) -> tuple[bool, ResultT | None]:
        """Await an RPC only while the dependency still has generation ``after``.

        Return (True, result) when the RPC succeeds and no replacement was
        installed meanwhile. Otherwise return (False, None) once a newer
        generation exists. A ``SupervisionError`` from the RPC waits for that
        replacement; ``stop_event`` can end this recovery wait, but it does not
        interrupt a healthy RPC. Other errors propagate. Internal tasks are
        cancelled and joined on exit.
        """

        call_task = asyncio.ensure_future(call)
        newer_task = asyncio.create_task(self.wait_newer(after=after))

        try:
            done, _ = await asyncio.wait(
                (call_task, newer_task),
                return_when=asyncio.FIRST_COMPLETED,
            )

            if newer_task in done:
                return False, None

            try:
                result = await call_task
            except SupervisionError:
                if stop_event is None:
                    await newer_task
                else:
                    await self.wait_newer_or_stop(after=after, stop_event=stop_event)

                return False, None

            if self._current() > after:
                return False, None

            return True, result
        finally:
            for task in (call_task, newer_task):
                if not task.done():
                    task.cancel()

            await asyncio.gather(call_task, newer_task, return_exceptions=True)


def is_dead_destination(message: UndeliverableMessageEnvelope) -> bool:
    """Return True if the message failed because its destination actor failed or stopped.

    Supervision reports such a failure to the owner of the destination, so a
    sender that only races with a replacement can drop the message. Other
    reasons, such as a malformed address or a broken link, return False.
    """

    error = message.error_msg()

    return "actor failed" in error or "actor stopped" in error


class KnownDestinations:
    """Actor mesh names whose failed deliveries are expected during replacement.

    Names come from ``actor_mesh_names``. A delivery failure can name either
    the mesh or one rank of it, so ``matches`` accepts both forms.
    """

    def __init__(self) -> None:
        """Start with no names; the owner adds them to ``names``."""

        self.names: set[str] = set()

    def matches(self, message: UndeliverableMessageEnvelope) -> bool:
        """Return True if the message was addressed to a known mesh or one of its ranks."""

        actor_name = str(message.dest().actor_id.actor_name)
        destination = str(message.dest())

        return any(
            actor_name == known_name
            or actor_name.startswith(f"{known_name}<")
            or known_name.startswith(f"{actor_name}-")
            or destination.startswith(f"{known_name}<")
            or f".{known_name}<" in destination
            for known_name in self.names
        )


class MeshRebindMixin(Generic[StateT]):
    """Installs one immutable snapshot of the current training actor meshes."""

    def _initialize_mesh_rebind(
        self,
        recoverable_dependencies: frozenset[MeshRole],
    ) -> None:
        """Initialize unbound generations and declare dependencies this actor can retry.

        Call once during actor construction. Recoverable dependencies let the
        actor recognize undeliverable messages from old meshes; they do not
        trigger replacement or automatically retry an RPC.
        """

        self._training_meshes: TrainingMeshes[StateT] | None = None
        self._mesh_rebind_condition = asyncio.Condition()
        self._mesh_gates = {
            role: GenerationGate(
                self._mesh_rebind_condition,
                lambda role=role: self.mesh_generation(role),
            )
            for role in MeshRole
        }
        self._recoverable_dependencies = recoverable_dependencies
        self._recoverable_destinations = KnownDestinations()

    @concurrent_endpoint
    async def rebind_meshes(
        self,
        meshes: TrainingMeshes[StateT],
    ) -> None:
        """Apply newer dependency bindings; return only after they are installed.

        Ignore identical or wholly stale snapshots. Reject a snapshot that is
        newer for one role but older for another. Apply the subclass hook before
        waking retry waiters, so they see the replacement references. Remember
        old recoverable names to recognize delayed delivery failures.
        """

        async with self._mesh_rebind_condition:
            newer_roles = frozenset(
                role
                for role in MeshRole
                if meshes.generation(role) > self.mesh_generation(role)
            )
            stale_roles = frozenset(
                role
                for role in MeshRole
                if meshes.generation(role) < self.mesh_generation(role)
            )

            if stale_roles:
                if not newer_roles:
                    return

                newer_names = ",".join(
                    role.value for role in MeshRole if role in newer_roles
                )
                stale_names = ",".join(
                    role.value for role in MeshRole if role in stale_roles
                )

                raise ValueError(
                    "conflicting training mesh generations: "
                    f"newer roles {newer_names}; stale roles {stale_names}"
                )

            if not newer_roles:
                return

            for role in newer_roles & self._recoverable_dependencies:
                self._recoverable_destinations.names.update(
                    await actor_mesh_names(meshes.binding(role).mesh)
                )

            await self._apply_mesh_rebind(meshes, newer_roles)
            self._training_meshes = meshes
            self._mesh_rebind_condition.notify_all()

    def mesh_generation(self, role: MeshRole) -> int:
        """Return the installed role generation, or -1 before initial binding."""

        return (
            self._training_meshes.generation(role)
            if self._training_meshes is not None
            else -1
        )

    def _handle_undeliverable_message(
        self,
        message: UndeliverableMessageEnvelope,
    ) -> bool:
        """Recognize a delivery failure from a recoverable current or old dependency.

        Return True when the destination matches a remembered actor name and
        log that recovery is pending. Return False for unrelated destinations.
        This method neither retries the message nor replaces the failed mesh.
        """

        if not self._recoverable_destinations.matches(message):
            return False

        logger.warning(
            "waiting for dependency rebind after undeliverable message "
            f"destination={message.dest().actor_id.actor_name} "
            f"error={message.error_msg()}"
        )

        return True

    def _handle_invalid_reference(
        self,
        message: UndeliverableMessageEnvelope,
    ) -> bool:
        """Drop a message to an actor that failed or stopped; fail on other reasons.

        A training actor sends only to peer role processes (their actors and
        RDMA managers) and to client-process actors that outlive the request.
        So a dead destination is a peer process that the client is replacing,
        and supervision reports that failure to the client.
        """

        if not is_dead_destination(message):
            return False

        logger.warning(
            "dropped message to a replaced peer "
            f"destination={message.dest().actor_id.actor_name} "
            f"error={message.error_msg()}"
        )

        return True

    async def wait_for_mesh_rebind_or_stop(
        self,
        role: MeshRole,
        *,
        after: int,
        stop_event: asyncio.Event,
    ) -> bool:
        """Wait for a role generation newer than 'after'; return False on stop_event.

        See ``GenerationGate.wait_newer_or_stop``.
        """

        return await self._mesh_gates[role].wait_newer_or_stop(
            after=after, stop_event=stop_event
        )

    async def wait_for_call_or_mesh_rebind(
        self,
        role: MeshRole,
        call: Awaitable[ResultT],
        *,
        after: int,
        stop_event: asyncio.Event | None = None,
    ) -> tuple[bool, ResultT | None]:
        """Await an RPC only while the role still belongs to generation 'after'.

        See ``GenerationGate.call_unless_replaced``.
        """

        return await self._mesh_gates[role].call_unless_replaced(
            call, after=after, stop_event=stop_event
        )

    async def _apply_mesh_rebind(
        self,
        meshes: TrainingMeshes[StateT],
        changed_roles: frozenset[MeshRole],
    ) -> None:
        """Install changed-role references before generation counters become visible.

        Subclasses must implement this hook. It runs under the rebind condition
        lock, so it must not wait for another rebind on this same actor.
        """

        raise NotImplementedError
