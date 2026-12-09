# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import final, Optional

from monarch._rust_bindings.monarch_hyperactor.context import Instance

@final
class SupervisionError(RuntimeError):
    """
    Custom exception for supervision-related errors in monarch_hyperactor.

    When a Python exception killed the actor at the root of the failure,
    ``__cause__`` is its ``ActorError``; otherwise there is no cause.
    """

    endpoint: str | None  # Settable attribute

# TODO: Make this an exception subclass
@final
class MeshFailure:
    """
    Contains details about a failure on a mesh. This can be from an ActorMesh,
    ProcMesh, or HostMesh.
    The __str__ of this failure will provide the origin resource (actor, proc, host)
    of the failure along with the reason.
    """
    @property
    def mesh(self) -> object: ...
    @property
    def mesh_name(self) -> str:
        """The name of the mesh that this failure occurred on. Can be compared
        to existing meshes names to determine identity"""
        ...

    @property
    def is_injected(self) -> bool:
        """Whether the reported actor failed directly through fault injection."""
        ...

    @property
    def actor_error(self) -> Exception | None:
        """The ``ActorError`` for the Python exception that killed the actor at
        the root of this failure, with the exception as its ``__cause__``.
        ``None`` if no Python exception killed it, as when its process died or
        it was aborted with a reason."""
        ...

    def report(self) -> str:
        """
        User-readable error report for this particular failure.
        """
        ...
