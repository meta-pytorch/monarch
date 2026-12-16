# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Shared actor mesh rebinding for Self-Play RL training."""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
from typing import Any, Generic, TypeVar

StateT = TypeVar("StateT")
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
