# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

r"""Exchange actor mesh references with another process through a rendezvous.

`serve` and `connect` are a rendezvous-facilitated exchange of actor mesh
references. A server calls `open_rendezvous()` and hands out the address it
returns. Each `serve` offers a mesh reference at that address, and each
`connect` asks for that reference while offering one of its own. Every call
names the actor class it expects the other side's mesh to offer, which
Python also uses to expose that mesh's endpoints, and the region it expects
of that mesh. When each side's mesh has a region the other accepts, and
offers the class it expects or a subclass of it, each side gets the other's
mesh reference. Classes are compared by qualified name, so both sides must
import them under the same name.

A concrete region means exactly that region, the scalar region included.
`ONE_RANK` accepts any one-rank region: a root client, an actor offering
itself from a labeled proc mesh, or a one-rank slice of a larger mesh. A
side that expects `ONE_RANK` receives one actor with the scalar shape; the
region the actor has in its own mesh doesn't come with it.

Both calls return the other side's mesh at once. Calls on it queue until the
pairing supplies the reference, and `initialized` reports the pairing.

A call offers a mesh reference it holds, or itself: a ready mesh, or the
caller's own instance, `context().actor_instance`. A mesh offers its
actor class: the class it was spawned with, or for a mesh received from a
rendezvous, the class it was received as. So a mesh received as `Peer` is
offered onward as a `Peer`, even if its actors are a subclass of `Peer`. An
instance crosses as a one-rank mesh reference to itself. So when a
connector offers its own instance, the server's `actor_addrs()` gives the
connector's address, and when it offers a mesh, the addresses of the
offered actors. Only the caller's own instance can be offered, so an
instance offer always names the caller. To offer another actor, offer a
mesh of it. A server that only wants to know who connected names `Actor`,
which every actor class extends, and expects connectors to offer their own
instances. Outside an actor, the caller's instance is the process's root
client, whose region is the scalar region, `Extent([], []).region`.

Each `serve` makes one offer that one matching connector can take. To accept
another connector, call `serve` again at the same address.

Use trusted addresses on a trusted network. Connected callers can invoke the
offered actors' endpoints. If an endpoint executes a function supplied by a
caller, that function runs in the serving actor's process with that
process's permissions.

## Example

Both processes know the same `Probe` class, which has a `snapshot`
endpoint. The server already has a ready one-rank `Probe` mesh named `probe`.
In both calls, `actor=` is what you offer. The class after the address
and `region=` describe what you expect back. Both signatures take a
class `type[T]` and return `T`, so passing `Probe` makes the pending
result a `Probe` for the type checker. Python uses the class to expose
endpoints, and the rendezvous checks both the class and the region: the
offered mesh must offer that class or a subclass of it.

The server opens a rendezvous and writes its address and the probe's
region as text to a file the connector can read. It offers the probe's
mesh in exchange for any mesh with the scalar region. It names `Actor`
because it only wants the address of whoever joins. The connector below
offers its own instance, so `client.actor_addrs()` gives the connector's
address.

```python
from pathlib import Path

from monarch._rust_bindings.monarch_hyperactor.shape import Extent
from monarch._src.actor.rendezvous import open_rendezvous, serve
from monarch.actor import Actor

address = open_rendezvous()
Path("probe.address").write_text(f"{address}\n{probe.region}\n", encoding="utf-8")
client: Actor = serve(
    address, Actor, actor=probe, region=Extent([], []).region
)
client.initialized.get()
print(client.actor_addrs()[0])
```

The connector runs in a separate process. It parses the address and
region from the file, offers its root client, and asks for a `Probe` with
that region.

```python
from pathlib import Path

from monarch._rust_bindings.monarch_hyperactor.shape import Region
from monarch._src.actor.rendezvous import connect, RendezvousAddr
from monarch.actor import context

address_text, region_text = Path("probe.address").read_text(encoding="utf-8").splitlines()
address = RendezvousAddr.from_str(address_text)
probe: Probe = connect(
    address, Probe, actor=context().actor_instance, region=Region.from_str(region_text)
)
print(probe.snapshot.call_one().get())
```
"""

from typing import cast, TypeVar

from monarch._rust_bindings.monarch_hyperactor import rendezvous as _rendezvous
from monarch._rust_bindings.monarch_hyperactor.rendezvous import (
    OneRank as OneRank,
    RendezvousAddr as RendezvousAddr,
)
from monarch._rust_bindings.monarch_hyperactor.shape import Extent, Region, Shape
from monarch._src.actor.actor_mesh import (
    _MeshInterface,
    Actor,
    ActorMesh,
    context,
    Instance,
)

T = TypeVar("T", bound=Actor)

# How long `connect` waits for an offer by default, in seconds.
DEFAULT_TIMEOUT: float = 10.0

# Pass as `region=` to expect one actor over any one-rank region. It arrives
# as one actor, with the scalar shape. A concrete region, the scalar region
# included, means exactly that region.
ONE_RANK: OneRank = OneRank()


def _received_shape(region: Region | OneRank) -> Shape:
    """The shape of the mesh a call returns: the region's own, or the scalar
    shape for `ONE_RANK`, whatever one-rank region the peer offers."""
    if isinstance(region, OneRank):
        return Extent([], []).region.as_shape()
    return region.as_shape()


def open_rendezvous() -> RendezvousAddr:
    """Open a rendezvous owned by the calling actor and return its address.

    Hand the address to connectors before the first `serve`. Use `str(address)`
    to share it as text and `RendezvousAddr.from_str` to read that text. The
    calling actor owns the rendezvous, or the process's root client outside
    an actor. Stopping that actor stops the rendezvous. A stopping or ended
    actor raises `RuntimeError`.
    """
    return _rendezvous.open_rendezvous(context().actor_instance._as_rust())


def serve(
    address: RendezvousAddr,
    Peer: type[T],
    *,
    actor: Actor | Instance,
    region: Region | OneRank,
) -> T:
    """Offer `actor` at `address` and return the connector's mesh, pending.

    `address` must come from `open_rendezvous()` called by this same actor;
    any other address raises `ValueError`. `Peer` is the class Python uses
    to expose the connector's mesh's endpoints, and the connector's mesh must
    offer `Peer` or a subclass of it; a server that only wants to know who
    connected names `Actor`. `region` is the region expected of the
    connector's mesh: the scalar region for a root client's instance, or
    `ONE_RANK` for one actor over any one-rank region, which arrives as one
    actor with the scalar shape.

    Return at once. Calls on the returned mesh queue until a connector pairs,
    and `initialized` reports the pairing. A connector whose mesh's region
    doesn't satisfy `region`, or doesn't offer `Peer` or a subclass of it, is
    refused, and this offer stays for a matching one. If the rendezvous stops
    in order with this offer in its queue, `initialized` and reply-bearing
    calls raise `RuntimeError`. They also raise it if the connector's
    reference fails the region or class check when it arrives, after that
    connector has taken the offer.

    These raise here, before anything is posted. Passing address text or a
    `Peer` that isn't a class raises `TypeError`. A class that isn't an actor
    class or can't be a mesh raises `ValueError`. A pending mesh offered as
    `actor` raises `ValueError`; wait for its `initialized` first. An
    instance other than the caller's own raises `ValueError`, and an `actor`
    that is neither a mesh nor an instance raises `TypeError`.

    A rendezvous that stopping has closed to new messages refuses the offer,
    and `serve` raises `RuntimeError` here. The opener waits, for a bounded
    time, for its rendezvous to stop before its `__cleanup__` runs, so a
    `serve` from that cleanup usually gets this error. An offer accepted
    just before the rendezvous closes can go unanswered, if the rendezvous
    stops before handling it.
    """
    # TJ-1: the class and the region's shape are prepared before anything
    # is posted.
    interface = _MeshInterface.of(Peer)
    shape = _received_shape(region)
    if isinstance(actor, ActorMesh):
        offered = (actor._python_actor_mesh(), actor.actor_class)
    elif isinstance(actor, Instance):
        offered = actor._as_rust()
    else:
        raise TypeError(
            f"cannot offer a {type(actor).__name__}: offer a mesh, or "
            "`context().actor_instance` to offer the calling actor"
        )
    inner = _rendezvous.serve(
        context().actor_instance._as_rust(), address, offered, region, Peer
    )
    return cast(T, ActorMesh(interface, "served", inner, shape, None))


def connect(
    address: RendezvousAddr,
    Served: type[T],
    *,
    actor: Actor | Instance,
    region: Region | OneRank,
    timeout: float = DEFAULT_TIMEOUT,
) -> T:
    """Ask for the mesh offered at `address`, offering `actor` in return.

    `Served` is the class Python uses to expose the offered mesh's
    endpoints, and the offered mesh must offer `Served` or a subclass of it.
    `region` is the complete region expected of the offered mesh, or
    `ONE_RANK` for one actor over any one-rank region, which arrives as one
    actor with the scalar shape. No actors are created or added.

    Return at once, before the pairing completes. Calls on the returned mesh
    queue until it does. `timeout` bounds the pairing, not later endpoint
    calls: it is how long this side waits, counted from the call once its
    arguments are checked. Just before sending, the rendezvous is asked to
    hold the request for the time left, less a margin (five seconds by
    default, `HYPERACTOR_REMOTE_RENDEZVOUS_REPLY_MARGIN`) or half the time
    left, whichever is smaller, and at most `rendezvous_max_wait`.
    Cancelling a wait on `initialized` leaves the request running, so a later
    wait on the same mesh still sees the pairing.

    These raise here, before sending. Passing address text raises `TypeError`.
    An invalid timeout raises `ValueError`. A `Served` that isn't a class
    raises `TypeError`, and one that isn't an actor class or can't be a mesh
    raises `ValueError`. A pending mesh offered as `actor` raises
    `ValueError`, as does an instance other than the caller's own, and an
    `actor` that is neither a mesh nor an instance raises `TypeError`.
    `Region(labels, slice)`, `Region.from_str` and unpickling raise
    `ValueError` for a region's bad parts when it is built.

    Later failures arrive through `initialized` and reply-bearing calls. A
    connection the rendezvous refuses raises `ValueError` there. It refuses
    a connection when either side's region or class doesn't match, keeping
    the offer for another connector, and when it stops while the request
    waits. A request that expires at the rendezvous, or gets no answer
    within `timeout`, raises `TimeoutError` there. A served
    reference that fails the region or class check when it arrives raises
    `RuntimeError` there, after the offer was taken, as does any other
    failure of the request. Fire-and-forget calls report no failure.
    """
    # TJ-1: the class and the region's shape are prepared before anything
    # is sent.
    interface = _MeshInterface.of(Served)
    shape = _received_shape(region)
    if isinstance(actor, ActorMesh):
        offered = (actor._python_actor_mesh(), actor.actor_class)
    elif isinstance(actor, Instance):
        offered = actor._as_rust()
    else:
        raise TypeError(
            f"cannot offer a {type(actor).__name__}: offer a mesh, or "
            "`context().actor_instance` to offer the calling actor"
        )
    inner = _rendezvous.connect(
        context().actor_instance._as_rust(),
        address,
        offered,
        region,
        Served,
        timeout,
    )
    return cast(T, ActorMesh(interface, "connected", inner, shape, None))
