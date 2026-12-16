# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Shared actor mesh rebinding for Self-Play RL training."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from enum import Enum
from typing import Any, Generic, TypeVar

from ..monarch_private import SupervisionError

StateT = TypeVar("StateT")
ResultT = TypeVar("ResultT")
MeshT = TypeVar("MeshT")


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

    replay_shards: MeshBinding[Any]
    learner: MeshBinding[Any]
    self_play: MeshBinding[Any]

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
