# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import final, Protocol

from monarch._rust_bindings.monarch_hyperactor.actor import PythonMessage
from monarch._rust_bindings.monarch_hyperactor.context import Instance
from monarch._rust_bindings.monarch_hyperactor.handle import Handle
from monarch._rust_bindings.monarch_hyperactor.pickle import PendingMessage
from monarch._rust_bindings.monarch_hyperactor.proc import ActorAddr
from monarch._rust_bindings.monarch_hyperactor.shape import Region
from typing_extensions import Self

class ActorMeshProtocol(Protocol):
    """
    Protocol defining the common interface for actor mesh and mesh ref.
    """

    def name(self) -> Handle[str]:
        """Get the name of the mesh."""
        ...

    def cast(
        self,
        message: PythonMessage,
        selection: str,
        instance: Instance,
    ) -> None:
        """Cast an already-resolved PythonMessage to actors."""
        ...

    def cast_unresolved(
        self,
        message: PendingMessage,
        selection: str,
        instance: Instance,
    ) -> None:
        """Cast a PendingMessage (which may contain unresolved async values) to actors."""
        ...
    # pyrefly: ignore [not-a-type]
    def new_with_region(self, region: Region) -> Self: ...
    def stop(self, instance: Instance, reason: str) -> Handle[None]: ...
    def _created(self) -> Handle[None]: ...
    def _is_created(self) -> bool: ...
    def initialized(self, instance: Instance) -> Handle[None]: ...

@final
class PythonActorMesh(ActorMeshProtocol):
    def actor_addrs(self) -> list[ActorAddr]:
        """The member addresses of a mesh that already exists, in rank order.
        A pending mesh raises `ValueError`."""
        ...

@final
class ActorSupervisionEvent:
    @property
    def actor_id(self) -> ActorAddr:
        """
        The actor address of the actor.
        """
        ...

    @property
    def actor_status(self) -> str:
        """
        Detailed actor status.
        """
        ...

def hold_gil_for_test(delay_secs: float, hold_secs: float) -> None:
    """
    Test utility that holds the GIL for a specified duration.

    This spawns a background thread that waits for `delay_secs` before
    acquiring the Python GIL, then holds it for `hold_secs`.

    Args:
        delay_secs: Seconds to wait before acquiring the GIL
        hold_secs: Seconds to hold the GIL
    """
    ...
