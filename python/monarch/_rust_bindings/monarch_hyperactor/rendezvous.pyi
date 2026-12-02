# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import final

from monarch._rust_bindings.monarch_hyperactor.actor_mesh import PythonActorMesh
from monarch._rust_bindings.monarch_hyperactor.context import Instance
from monarch._rust_bindings.monarch_hyperactor.shape import Region

@final
class RendezvousAddr:
    """A parsed rendezvous address, `id@location`: a supported transport, a
    location you can dial, and no `?join=` suffix. Parsing checks the
    address's form, not that a rendezvous is running there; `connect` finds
    that out."""

    @staticmethod
    def from_str(text: str) -> RendezvousAddr:
        """Parse the published address, or raise `ValueError`."""
        ...

    def __str__(self) -> str: ...

@final
class OneRank:
    """Expect one actor over any one-rank region. Python's `ONE_RANK` is the
    one instance a program needs."""

    def __init__(self) -> None: ...
    def __repr__(self) -> str: ...

def open_rendezvous(instance: Instance) -> RendezvousAddr:
    """Open a rendezvous owned by the actor represented by `instance`.

    Called by Python's `open_rendezvous()`, which supplies the calling actor's
    instance, or the process's root client outside an actor. Return the
    address to hand to connectors. Stopping the owning actor stops the
    rendezvous. A stopping or ended actor raises `RuntimeError`.
    """
    ...

def serve(
    instance: Instance,
    address: RendezvousAddr,
    offered: Instance | tuple[PythonActorMesh, type],
    expects: Region | OneRank,
    expects_class: type,
) -> PythonActorMesh:
    """Post one offer at `address` and return the connector's mesh, pending.

    Called by Python's `serve()`. `address` must have been opened by the actor
    represented by `instance`; any other address raises `ValueError`.
    `offered` is a mesh with its Python class, or `instance` itself, offered
    over its one-rank region; any other instance raises `ValueError`. A mesh
    received from a rendezvous offers the class it was received as. The
    returned mesh has region `expects`, or the scalar region for `OneRank`.
    A connector whose mesh's region doesn't satisfy `expects`, or whose
    class's ancestry lacks `expects_class`, is refused, and the offer stays.
    A rendezvous that stopping has closed to new messages refuses the offer,
    which raises `RuntimeError`.
    """
    ...

def connect(
    instance: Instance,
    address: RendezvousAddr,
    offered: Instance | tuple[PythonActorMesh, type],
    expects: Region | OneRank,
    expects_class: type,
    timeout_secs: float,
) -> PythonActorMesh:
    """Ask for the mesh offered at `address` and return it, pending.

    Called by Python's `connect()`. `offered` is a mesh with its Python class,
    or `instance` itself, offered over its one-rank region. Raise `ValueError`
    for an invalid timeout or offer, including another instance,
    before sending. A rejection, an expiry, or a region or class mismatch
    fails the returned mesh, not the caller.
    """
    ...
