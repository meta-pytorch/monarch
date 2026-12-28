# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Helper program launched by `test_rendezvous.py` to test cross-process exchanges.

This program starts a `Probe` actor, opens a rendezvous outside an actor, and
offers the probe there, one connector at a time. Monarch's built-in client
actor owns the rendezvous; exiting this helper ends it. The test, running in
another process, connects to the probe and calls its endpoints.

Run as `rendezvous_owner DIR`, where `DIR` is the test's temporary directory.
The helper writes the rendezvous address and the probe's region, one per line,
to `DIR/address`, before any connector starts. It appends each connector's
address to `DIR/peers`, as read from the reference its `accept` returns.

`exit` on stdin, or end of input, exits the helper process.
"""

import os
import sys
import threading
from _thread import LockType
from collections.abc import Callable
from typing import TypeVar

from monarch._rust_bindings.monarch_hyperactor.shape import Extent
from monarch._src.actor import rendezvous
from monarch._src.actor.rendezvous import RendezvousAddr
from monarch.actor import Actor, context, endpoint, this_proc

TResult = TypeVar("TResult")


class State:
    """A value kept in the serving process to test shared remote state.

    Separate connections to `Probe` must see each other's changes to it.
    """

    def __init__(self) -> None:
        """Start with zero and a lock shared by readers and writers."""
        # Readers and writers use the same lock to protect `value`.
        self.lock: LockType = threading.Lock()
        # The value clients inspect and change through the probe's endpoints.
        self.value: int = 0

    def set(self, value: int) -> int:
        """Replace the value and return the value immediately before this update."""
        with self.lock:
            # Read and replace together, before another caller can change it.
            previous, self.value = self.value, value
        return previous


# Each process importing this helper has its own `STATE`. Every `Probe` in
# that process uses this same object, rather than a copy passed during spawn.
STATE: State = State()


class Probe(Actor):
    """The actor reached by clients connecting through the rendezvous.

    Its endpoints let the test read shared state and run a function in the
    serving process, proving that calls reach the existing actor.
    """

    @endpoint
    def read(self) -> int:
        """Return this process's shared value while holding its lock."""
        with STATE.lock:
            return STATE.value

    @endpoint
    def actor_id(self) -> str:
        """Return this actor's address, to tell this probe from any other."""
        return str(context().actor_instance.actor_id)

    @endpoint
    def run(self, fn: Callable[[State], TResult]) -> TResult:
        """Run a trusted test function against this process's shared state.

        Return the function's result. Tests use this to change the state
        or report the serving process's PID, not the connecting client's PID.
        """
        return fn(STATE)


def write(path: str, text: str) -> None:
    """Write the address file for the test process to read."""
    with open(path, "w") as f:
        f.write(text)


def accept_connectors(address: RendezvousAddr, probe: Probe, path: str) -> None:
    """Offer the probe to one connector at a time and record each one.

    Runs in this helper's background thread. Each connector offers its root
    client, a single actor in no mesh, so the server expects the scalar region
    and names `Actor`, which accepts any class. `path` is the `peers` file in
    the test's temporary directory.
    """
    root_client = Extent([], []).region
    while True:
        connector = rendezvous.accept(address, Actor, actor=probe, region=root_client)
        connector.initialized.get()
        with open(path, "a") as f:
            f.write(f"{connector.actor_addrs()[0]}\n")


def main() -> None:
    directory = sys.argv[1]
    probe = this_proc().spawn("probe", Probe)
    probe.initialized.get()
    address = rendezvous.open()
    threading.Thread(
        target=accept_connectors,
        args=(address, probe, os.path.join(directory, "peers")),
        daemon=True,
    ).start()
    write(os.path.join(directory, "address"), f"{address}\n{probe.region}\n")

    for line in sys.stdin:
        if line.strip() == "exit":
            break
    os._exit(0)


if __name__ == "__main__":
    # A worker cannot import this script's `__main__` actor classes. Load a
    # second copy as `rendezvous_owner` and call its `main()`, so the actors
    # pickle by their importable module name rather than shipping their
    # definitions.
    import rendezvous_owner

    rendezvous_owner.main()
