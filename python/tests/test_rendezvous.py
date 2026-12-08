# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Test `accept` and `connect`, a rendezvous-facilitated exchange of actor mesh
references.

Cross-process cases start `rendezvous_owner.py` in a separate Python process.
That helper opens a rendezvous outside an actor and offers its `Probe` there,
one connector at a time, recording each connector's address. This test process
reads the address and the probe's region from a file and connects, offering its
own root client. A fresh interpreter avoids inheriting an actor runtime from
the test process through a fork.

In-process cases open the rendezvous in this test process and exchange meshes
between this process's root client and actors it spawns.

Startup and cleanup waits are bounded. Cleanup asks the helper to exit; on
timeout it kills the child and makes a bounded wait to reap it.

The invariants named here are in `monarch_hyperactor/src/rendezvous.rs`.
"""

import asyncio
import math
import os
import pickle
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, cast, NamedTuple
from unittest.mock import MagicMock, patch

import pytest
import rendezvous_owner
from monarch._rust_bindings.monarch_hyperactor.shape import Extent, Region
from monarch._rust_bindings.monarch_hyperactor.supervision import SupervisionError
from monarch._src.actor import rendezvous
from monarch._src.actor.actor_mesh import ActorMesh, context, Instance
from monarch._src.actor.rendezvous import ONE_RANK, OneRank, RendezvousAddr
from monarch.actor import (
    Actor,
    ClientHooks,
    endpoint,
    MeshFailure,
    set_client_hooks,
    this_host,
    this_proc,
)
from rendezvous_owner import Probe

# Seconds allowed for helper startup, ordinary endpoint calls, and each
# cleanup wait.
WAIT: float = 30.0

# The region a root client offers: a single actor in no mesh.
ROOT_CLIENT: Region = Extent([], []).region


class Owner(NamedTuple):
    """The helper process, its control files, and what it handed out."""

    # Child interpreter hosting `Probe` and the rendezvous.
    process: subprocess.Popen[str]
    # Temporary directory shared by this test and the helper through file paths.
    directory: str
    # The rendezvous address read from `directory/address`.
    address: RendezvousAddr
    # The probe's region, read from the same file.
    region: Region


class Peer(Actor):
    """An actor spawned in this test's procs, for in-process exchanges."""

    @endpoint
    def pid(self) -> int:
        """Report this actor's process, to tell ranks apart."""
        return os.getpid()

    @endpoint
    def connect_back(self, address: RendezvousAddr, region_text: str) -> str:
        """Connect to `address`, offering this actor's own instance.

        Return this actor's address, so the test can compare it with what the
        server received.
        """
        own = context().actor_instance
        offered = rendezvous.connect(
            address,
            Peer,
            actor=own,
            region=Region.from_str(region_text),
            timeout=WAIT,
        )
        offered.initialized.get(timeout=WAIT)
        return str(own.actor_id)

    @endpoint
    def offer_self(self) -> tuple[RendezvousAddr, str]:
        """Open a rendezvous and offer this actor's own instance there to a
        root client. Return the address and this actor's address."""
        address = rendezvous.open()
        own = context().actor_instance
        rendezvous.accept(address, Actor, actor=own, region=ROOT_CLIENT)
        return address, str(own.actor_id)

    @endpoint
    def receive(
        self, address: RendezvousAddr, region: Region | OneRank
    ) -> tuple[str, list[str]]:
        """Connect to `address` expecting `region`, offering this actor's own
        instance. Return the received mesh's region and member addresses."""
        received = rendezvous.connect(
            address, Actor, actor=context().actor_instance, region=region, timeout=WAIT
        )
        received.initialized.get(timeout=WAIT)
        return str(received.region), [str(addr) for addr in received.actor_addrs()]


class Specialist(Peer):
    """A subclass of `Peer`, to show that asking for a base class matches it."""


def _launch(directory: str) -> subprocess.Popen[str]:
    """Start the serving helper in an independent Python process."""
    env = dict(os.environ)
    if "FB_XAR_INVOKED_NAME" in os.environ:
        # Meta's packaged test executable (PAR) carries Python and its
        # dependencies. Re-enter it with the helper as its main module.
        command = [sys.argv[0], directory]
        env["PAR_MAIN_OVERRIDE"] = "rendezvous_owner"
        # Keep the helper and its dependencies importable in the child.
        env["PYTHONPATH"] = os.pathsep.join(sys.path)
    else:
        # Outside a packaged test, use this interpreter to run the helper file.
        command = [
            sys.executable,
            os.path.abspath(rendezvous_owner.__file__),
            directory,
        ]
    # stdin is the control channel. Leave stdout and stderr inherited so
    # helper errors appear in the test's output rather than a hidden pipe.
    return subprocess.Popen(command, env=env, stdin=subprocess.PIPE, text=True)


def _wait_for_file(path: str, process: subprocess.Popen[str]) -> str:
    """Wait for a complete helper file and return its text.

    While waiting, fail early if the helper exits; otherwise fail after
    `WAIT` seconds. The address file is complete once it has two lines.
    """
    deadline = time.monotonic() + WAIT
    while time.monotonic() < deadline:
        if os.path.exists(path):
            with open(path) as f:
                text = f.read()
            if text.count("\n") >= 2:
                return text
        assert process.poll() is None, f"the owner exited with {process.returncode}"
        time.sleep(0.1)
    raise AssertionError(f"{path} did not appear within {WAIT}s")


def _send(owner: Owner, command: str) -> None:
    """Send one command to the helper through its stdin, flushing it immediately."""
    assert owner.process.stdin is not None
    owner.process.stdin.write(command + "\n")
    owner.process.stdin.flush()


@contextmanager
def _owner() -> Iterator[Owner]:
    """Yield the helper's address and region, then stop and reap the helper.

    Cleanup runs even if startup fails before yielding. Each graceful-exit and
    forced-reap wait is bounded by `WAIT`; stdin is closed even if either wait
    fails.
    """
    with tempfile.TemporaryDirectory() as directory:
        process = _launch(directory)
        try:
            text = _wait_for_file(os.path.join(directory, "address"), process)
            address_text, region_text = text.splitlines()
            yield Owner(
                process,
                directory,
                RendezvousAddr.from_str(address_text),
                Region.from_str(region_text),
            )
        finally:
            try:
                process.communicate("exit\n", timeout=WAIT)
            except subprocess.TimeoutExpired:
                # Force-stop our unresponsive child, then reap it within
                # another deadline. Do not signal a process group after reaping.
                process.kill()
                process.wait(timeout=WAIT)
            finally:
                # `communicate()` can time out before closing its stdin pipe.
                assert process.stdin is not None
                process.stdin.close()


def _peers(owner: Owner) -> list[str]:
    """Read the connector addresses recorded by the helper.

    Repeated addresses count as separate pairings. A missing file means
    nothing has been recorded yet.
    """
    path = os.path.join(owner.directory, "peers")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return f.read().split()


def _wait_for_peers(owner: Owner, count: int) -> None:
    """Wait for exactly `count` recorded pairings, failing on extras."""
    deadline = time.monotonic() + WAIT
    while len(_peers(owner)) < count and time.monotonic() < deadline:
        time.sleep(0.1)
    assert len(_peers(owner)) == count, _peers(owner)


def _connect(owner: Owner, timeout: float = WAIT) -> Probe:
    """Connect to the helper's probe, offering this process's root client."""
    return rendezvous.connect(
        owner.address,
        Probe,
        actor=context().actor_instance,
        region=owner.region,
        timeout=timeout,
    )


def _root_id() -> str:
    """This process's root client address, as the helper records it."""
    return str(context().actor_instance.actor_id)


def _process_state(pid: int) -> str:
    """Return the single-letter scheduler state of `pid` (e.g. "T" when stopped)."""
    if sys.platform == "linux":
        with open(f"/proc/{pid}/stat") as f:
            # The process name in parentheses can contain spaces and parentheses.
            return f.read().rsplit(")", 1)[1].split()[0]
    # No procfs on macOS; ps reports the state first, followed by flag letters.
    return subprocess.check_output(
        ["ps", "-o", "state=", "-p", str(pid)], text=True
    ).strip()[:1]


@contextmanager
def _held_owner(owner: Owner) -> Iterator[None]:
    """Hold all of the helper's threads, then resume it even on assertion failure."""
    try:
        owner.process.send_signal(signal.SIGSTOP)
        deadline = time.monotonic() + WAIT
        while _process_state(owner.process.pid) != "T":
            assert owner.process.poll() is None, "the owner exited before it was held"
            assert time.monotonic() < deadline, "the owner never acknowledged SIGSTOP"
            time.sleep(0.01)
        yield
    finally:
        owner.process.send_signal(signal.SIGCONT)


@pytest.mark.timeout(120)
def test_the_address_and_region_exist_before_any_connector() -> None:
    """The helper hands out its address and region before anyone connects."""
    with _owner() as owner:
        # The fixture parsed both values from the helper's file, and nothing
        # has connected yet.
        assert _peers(owner) == []
        assert _connect(owner).read.call_one().get(timeout=WAIT) == 0
        _wait_for_peers(owner, 1)


@pytest.mark.timeout(120)
def test_connections_share_the_offered_actor_and_the_server_sees_each_connector() -> (
    None
):
    """Two connections reach one remote state, and the server gets a reference
    to the connecting root client from each of its two accepts."""
    with _owner() as owner:
        first = _connect(owner)
        assert first.read.call_one().get(timeout=WAIT) == 0
        # The function executes in the helper, not in this test process.
        assert first.run.call_one(lambda state: os.getpid()).get(timeout=WAIT) == (
            owner.process.pid
        )
        assert first.run.call_one(lambda state: state.set(7)).get(timeout=WAIT) == 0

        # A new connection must see the first connection's change.
        second = _connect(owner)
        assert second.read.call_one().get(timeout=WAIT) == 7
        # Both connections reach the same probe, not just the same process,
        # and each reference names the actor that answers.
        probe_id = first.actor_id.call_one().get(timeout=WAIT)
        assert second.actor_id.call_one().get(timeout=WAIT) == probe_id
        assert [str(addr) for addr in first.actor_addrs()] == [probe_id]
        assert [str(addr) for addr in second.actor_addrs()] == [probe_id]

        # Both connections come from this process's root client, and each of
        # the server's references names it.
        _wait_for_peers(owner, 2)
        assert _peers(owner) == [_root_id(), _root_id()]


def test_any_dialable_transport_parses() -> None:
    """Address text at any transport the dial parser accepts parses and
    prints the same."""
    # RDV-9 in `hyperactor_remote`'s rendezvous.
    actor_id = str(rendezvous.open()).split("@", 1)[0]
    for location in [
        "tls://devhost.example.com:2345",
        "metaquic://devhost.example.com:2345",
        "vsock://3:2345",
    ]:
        text = f"{actor_id}@{location}"
        assert str(RendezvousAddr.from_str(text)) == text


def test_a_malformed_address_is_rejected_when_parsed() -> None:
    """Malformed or bind-only address text raises `ValueError`."""
    # TJ-1: see this module's docstring.
    for address in ["not an address", "rendezvous.x@tcp://0.0.0.0:0"]:
        with pytest.raises(ValueError, match="rendezvous address"):
            RendezvousAddr.from_str(address)


@pytest.mark.timeout(120)
def test_an_opened_address_round_trips_through_text() -> None:
    """An opener can accept through the address it parsed from its own text,
    and the address survives pickling."""
    # TJ-1 and TJ-5: see this module's docstring.
    address = rendezvous.open()
    parsed = RendezvousAddr.from_str(str(address))
    assert str(parsed) == str(address)
    assert str(pickle.loads(pickle.dumps(address))) == str(address)

    root = context().actor_instance
    accepted = rendezvous.accept(parsed, Actor, actor=root, region=ROOT_CLIENT)
    connected = rendezvous.connect(address, Actor, actor=root, region=ROOT_CLIENT)
    accepted.initialized.get(timeout=WAIT)
    connected.initialized.get(timeout=WAIT)


def test_accept_and_connect_require_a_typed_address() -> None:
    """Even valid address text must be parsed before use."""
    # TJ-1: see this module's docstring. Pass the wrong type on purpose.
    address_text: Any = str(rendezvous.open())
    root = context().actor_instance
    with pytest.raises(TypeError, match="RendezvousAddr"):
        rendezvous.accept(address_text, Actor, actor=root, region=ROOT_CLIENT)
    with pytest.raises(TypeError, match="RendezvousAddr"):
        rendezvous.connect(address_text, Actor, actor=root, region=ROOT_CLIENT)


@pytest.mark.timeout(120)
@pytest.mark.parametrize("timeout", [0.0, -1.0, math.nan, math.inf, 1e300, 1e19])
def test_an_invalid_timeout_is_rejected_before_connecting(timeout: float) -> None:
    """Reject invalid timeouts without reaching the server.

    A subsequent valid connection takes the server's offer, which shows the
    rejected call spent nothing.
    """
    # TJ-1: see this module's docstring.
    with _owner() as owner:
        with pytest.raises(ValueError, match="invalid timeout"):
            _connect(owner, timeout=timeout)
        _connect(owner).read.call_one().get(timeout=WAIT)
        _wait_for_peers(owner, 1)
        # Allow an extra pairing from the rejected call to show up.
        time.sleep(1.0)
        assert len(_peers(owner)) == 1, _peers(owner)


def test_a_malformed_or_overflowing_region_is_rejected() -> None:
    """Region text goes through the checked constructor."""
    # TJ-1: see this module's docstring.
    for text in [
        "gpus=2/",
        "gpus=2",
        f"gpus=2/{sys.maxsize * 2 + 1}",
        f"{sys.maxsize * 2 + 1}+gpus=2/1",
    ]:
        with pytest.raises(ValueError, match="invalid region"):
            Region.from_str(text)


def test_regions_round_trip_through_text() -> None:
    """A scalar region, an actor's one-rank region and a non-contiguous slice
    survive `str` and `Region.from_str` exactly."""
    for text in ["", "3+gpus=1/2", "1+gpus=2/2"]:
        parsed = Region.from_str(text)
        assert str(parsed) == text
        assert Region.from_str(str(parsed)) == parsed
    assert Region.from_str("") == ROOT_CLIENT
    # Starting from constructed regions: labels the parser could misread
    # bare, or that print with escapes, still round-trip.
    for label in ["1", "a b", "x\u0301", "it's"]:
        constructed = Extent([label], [2]).region
        assert Region.from_str(str(constructed)) == constructed


@pytest.mark.timeout(120)
def test_accept_needs_an_address_this_actor_opened() -> None:
    """`accept` refuses an address another actor opened, in another process or
    in this one, and the opener can still accept there."""
    # TJ-5: see this module's docstring.
    probe = this_proc().spawn("probe", Probe)
    probe.initialized.get(timeout=WAIT)
    with _owner() as owner:
        with pytest.raises(ValueError, match="wasn't opened by this actor"):
            rendezvous.accept(owner.address, Actor, actor=probe, region=ROOT_CLIENT)

    address = rendezvous.open()
    intruder = this_proc().spawn("intruder", Intruder)
    intruder.initialized.get(timeout=WAIT)
    assert intruder.try_accept.call_one(address).get(timeout=WAIT) == "refused"
    client = rendezvous.accept(address, Actor, actor=probe, region=ROOT_CLIENT)
    connected = rendezvous.connect(
        address, Probe, actor=context().actor_instance, region=probe.region
    )
    assert connected.read.call_one().get(timeout=WAIT) == 0
    client.initialized.get(timeout=WAIT)


class Intruder(Actor):
    """Tries to accept at an address another actor in its process opened."""

    @endpoint
    def try_accept(self, address: RendezvousAddr) -> str:
        try:
            rendezvous.accept(
                address, Actor, actor=context().actor_instance, region=ROOT_CLIENT
            )
        except ValueError as e:
            assert "wasn't opened by this actor" in str(e)
            return "refused"
        return "accepted"


def test_actor_is_required_and_must_be_the_callers_own() -> None:
    """Omitting `actor` is a `TypeError`; another instance is refused."""
    # TJ-1: see this module's docstring.
    address = rendezvous.open()
    missing_actor: dict[str, Any] = {"region": ROOT_CLIENT}
    with pytest.raises(TypeError):
        rendezvous.connect(address, Probe, **missing_actor)

    # An actor in this process tries to offer this test's root client.
    _ROOT.append(context().actor_instance)
    foreigner = this_proc().spawn("foreigner", Offerer)
    foreigner.initialized.get(timeout=WAIT)
    assert foreigner.offer_root.call_one(address).get(timeout=WAIT) == "refused"


# The root client's instance, for `Offerer` to try offering. An actor on this
# process's proc can read it, but it isn't that actor's own instance.
_ROOT: list[Instance] = []


class Offerer(Actor):
    """Tries to offer an instance that isn't its own."""

    @endpoint
    def offer_root(self, address: RendezvousAddr) -> str:
        try:
            rendezvous.connect(address, Probe, actor=_ROOT[0], region=ROOT_CLIENT)
        except ValueError as e:
            assert "caller's own" in str(e)
            return "refused"
        return "accepted"


class SelfOfferer(Actor):
    """Offers its own actor object where a mesh or an instance belongs."""

    @endpoint
    def accept_self(self) -> str:
        try:
            rendezvous.accept(rendezvous.open(), Actor, actor=self, region=ROOT_CLIENT)
        except TypeError as e:
            assert "context().actor_instance" in str(e)
            return "refused"
        return "accepted"

    @endpoint
    def connect_self(self, address: RendezvousAddr) -> str:
        try:
            rendezvous.connect(address, Probe, actor=self, region=ROOT_CLIENT)
        except TypeError as e:
            assert "context().actor_instance" in str(e)
            return "refused"
        return "accepted"


def test_offering_an_actor_object_is_a_type_error() -> None:
    """An actor's `self` type-checks as an offer but is neither a mesh nor an
    instance, so `accept` and `connect` refuse it."""
    # TJ-1: see this module's docstring.
    address = rendezvous.open()
    offerer = this_proc().spawn("self_offerer", SelfOfferer)
    offerer.initialized.get(timeout=WAIT)
    assert offerer.accept_self.call_one().get(timeout=WAIT) == "refused"
    assert offerer.connect_self.call_one(address).get(timeout=WAIT) == "refused"


class FieldNamedEndpoint(Actor):
    """Has an endpoint named like a mesh field, so it can't be a mesh."""

    @endpoint
    def _inner(self) -> None:
        pass


@pytest.mark.parametrize(
    "expected,error",
    [(42, TypeError), (int, ValueError), (FieldNamedEndpoint, ValueError)],
)
def test_a_class_that_cannot_be_a_mesh_never_reaches_the_binding(
    expected: Any, error: type[Exception]
) -> None:
    """`accept` and `connect` check the class they expect before calling the
    binding. A value that isn't a class, a class that isn't an actor, and a
    class that can't be a mesh raise without posting or sending anything."""
    # TJ-1: see this module's docstring.
    root = context().actor_instance
    address = rendezvous.open()
    binding = MagicMock()
    binding.accept.side_effect = AssertionError("posted before checking the class")
    binding.connect.side_effect = AssertionError("sent before checking the class")
    with patch.object(rendezvous, "_rendezvous", binding):
        with pytest.raises(error):
            rendezvous.accept(address, expected, actor=root, region=ROOT_CLIENT)
        with pytest.raises(error):
            rendezvous.connect(address, expected, actor=root, region=ROOT_CLIENT)
    binding.accept.assert_not_called()
    binding.connect.assert_not_called()


@pytest.mark.timeout(120)
def test_an_accept_refused_for_its_class_leaves_the_address_free() -> None:
    """An `accept` whose expected class can't be a mesh raises before posting, so
    the next connector pairs with the next `accept` at that address."""
    # TJ-1: see this module's docstring.
    probe = this_proc().spawn("freed_probe", Probe)
    probe.initialized.get(timeout=WAIT)
    address = rendezvous.open()
    with pytest.raises(ValueError, match="attribute=_inner,"):
        rendezvous.accept(address, FieldNamedEndpoint, actor=probe, region=ROOT_CLIENT)

    client = rendezvous.accept(address, Actor, actor=probe, region=ROOT_CLIENT)
    connected = rendezvous.connect(
        address, Probe, actor=context().actor_instance, region=probe.region
    )
    assert connected.read.call_one().get(timeout=WAIT) == 0
    client.initialized.get(timeout=WAIT)


# What `CleanupServer.__cleanup__` got from `accept`, for the test to read. The
# actor runs on this process's proc, so it shares this list.
_CLEANUP_ACCEPTS: list[str] = []


class CleanupServer(Actor):
    """Opens a rendezvous, then accepts through it from its own cleanup."""

    def __init__(self) -> None:
        self._address: RendezvousAddr | None = None

    @endpoint
    def open_address(self) -> None:
        self._address = rendezvous.open()

    def __cleanup__(self, exc: Exception | None) -> None:
        assert self._address is not None
        try:
            rendezvous.accept(
                self._address,
                Actor,
                actor=context().actor_instance,
                region=ROOT_CLIENT,
            )
        except RuntimeError as e:
            _CLEANUP_ACCEPTS.append(f"RuntimeError: {e}")
            return
        _CLEANUP_ACCEPTS.append("accepted")


@pytest.mark.timeout(120)
def test_accept_from_the_openers_cleanup_raises() -> None:
    """The opener's rendezvous stops before its `__cleanup__` runs, so an `accept`
    from that cleanup raises `RuntimeError` instead of returning a mesh that
    nothing will answer."""
    # TJ-7: see this module's docstring.
    server = this_proc().spawn("cleanup_server", CleanupServer)
    server.open_address.call_one().get(timeout=WAIT)
    server.stop().get(timeout=WAIT)
    assert len(_CLEANUP_ACCEPTS) == 1, _CLEANUP_ACCEPTS
    assert _CLEANUP_ACCEPTS[0].startswith(
        "RuntimeError: the rendezvous refused the offer"
    ), _CLEANUP_ACCEPTS


class Opener(Actor):
    """Opens a rendezvous and offers a mesh it was given, not itself."""

    @endpoint
    def open_and_accept(self, probe: Probe) -> RendezvousAddr:
        address = rendezvous.open()
        rendezvous.accept(address, Actor, actor=probe, region=ROOT_CLIENT)
        return address


class RecordingHooks(ClientHooks):
    """Records the failures that reach this process's root client."""

    def __init__(self) -> None:
        self.failures: list[MeshFailure] = []

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.failures.append(failure)
        return True


@pytest.mark.timeout(120)
def test_a_rendezvous_ends_with_the_actor_that_opened_it() -> None:
    """Once its opener has stopped, the rendezvous pairs no connector, even one
    matching the offer it accepted, and the failure stays on the connector's
    pending mesh."""
    # TJ-3/TJ-4: see this module's docstring.
    hooks = RecordingHooks()
    set_client_hooks(hooks)
    try:
        # Spawned here rather than by the opener, so it outlives the opener.
        probe = this_proc().spawn("outliving_probe", Probe)
        probe.initialized.get(timeout=WAIT)
        opener = this_proc().spawn("opener", Opener)
        address = opener.open_and_accept.call_one(probe).get(timeout=WAIT)
        opener.stop().get(timeout=WAIT)

        # A rendezvous that outlived its opener would pair this connector with
        # the probe offer, whether it queued the offer before the stop or after.
        connected = rendezvous.connect(
            address,
            Probe,
            actor=context().actor_instance,
            region=probe.region,
            timeout=3.0,
        )
        with pytest.raises(TimeoutError, match="no reply from the rendezvous"):
            connected.initialized.get(timeout=WAIT)
        assert probe.read.call_one().get(timeout=WAIT) == 0
        assert hooks.failures == [], hooks.failures
    finally:
        set_client_hooks(None)


@pytest.mark.timeout(120)
def test_a_connection_reaches_every_rank_of_the_offered_mesh() -> None:
    """Connecting preserves the offered ranks and selection by dimension label."""
    peers = this_host().spawn_procs(per_host={"gpus": 2}).spawn("peers", Peer)
    peers.initialized.get(timeout=WAIT)
    address = rendezvous.open()
    accepted = rendezvous.accept(address, Actor, actor=peers, region=ROOT_CLIENT)
    connected = rendezvous.connect(
        address, Peer, actor=context().actor_instance, region=peers.region
    )
    pids = list(peers.pid.call().get(timeout=WAIT).values())
    assert len(set(pids)) == 2
    assert list(connected.pid.call().get(timeout=WAIT).values()) == pids
    assert connected.slice(gpus=1).pid.call_one().get(timeout=WAIT) == pids[1]
    accepted.initialized.get(timeout=WAIT)
    assert accepted.actor_addrs() == [context().actor_instance.actor_id]


@pytest.mark.timeout(120)
def test_a_slice_keeps_its_physical_ranks_both_ways() -> None:
    """A non-contiguous slice keeps its physical ranks when offered, and its
    second actor offers its own instance with offset 3, label and stride 2."""
    # TJ-2: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 4})
    try:
        peers = procs.spawn("peers", Peer)
        peers.initialized.get(timeout=WAIT)
        pids = list(peers.pid.call().get(timeout=WAIT).values())
        assert len(set(pids)) == 4
        # Spawned over the sliced procs, so each actor's own instance belongs
        # to the slice and offers its one-rank part of it.
        selected = procs.slice(gpus=slice(1, 4, 2)).spawn("selected", Peer)
        selected.initialized.get(timeout=WAIT)
        assert str(selected.region) == "1+gpus=2/2"

        # Offered: the connector reaches the original physical ranks.
        address = rendezvous.open()
        rendezvous.accept(address, Actor, actor=selected, region=ROOT_CLIENT)
        connected = rendezvous.connect(
            address, Peer, actor=context().actor_instance, region=selected.region
        )
        assert cast(ActorMesh, connected)._shape.region == selected.region
        assert list(connected.pid.call().get(timeout=WAIT).values()) == [
            pids[1],
            pids[3],
        ]
        assert connected.slice(gpus=1).pid.call_one().get(timeout=WAIT) == pids[3]

        # Offered as an instance: the second selected actor connects back,
        # offering itself, and the server receives its one-rank slice.
        expected = Region.from_str("3+gpus=1/2")
        client = rendezvous.accept(address, Actor, actor=selected, region=expected)
        own_id = (
            selected.slice(gpus=1)
            .connect_back.call_one(address, str(selected.region))
            .get(timeout=WAIT)
        )
        client.initialized.get(timeout=WAIT)
        assert client.region == expected
        assert [str(addr) for addr in client.actor_addrs()] == [own_id]
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_wrong_region_leaves_the_offer_in_place_in_both_directions() -> None:
    """A mismatch in either direction refuses that connector only; a matching
    connector then pairs with the same accept, without the server posting again."""
    # TJ-2/TJ-3: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 4})
    try:
        peers = procs.spawn("peers", Peer)
        peers.initialized.get(timeout=WAIT)
        selected = peers.slice(gpus=slice(1, 4, 2))
        selected.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        client = rendezvous.accept(address, Actor, actor=selected, region=ROOT_CLIENT)
        root = context().actor_instance

        # The connector expects the same sizes at another offset and stride.
        wrong = rendezvous.connect(
            address, Peer, actor=root, region=Region.from_str("gpus=2/1")
        )
        with pytest.raises(ValueError, match="the connector expects"):
            wrong.initialized.get(timeout=WAIT)

        # The server expects a root client, but this connector offers a mesh.
        mesh_offer = rendezvous.connect(
            address, Peer, actor=peers, region=selected.region
        )
        with pytest.raises(ValueError, match="the server expects"):
            mesh_offer.initialized.get(timeout=WAIT)

        with pytest.raises(TimeoutError):
            client.initialized.get(timeout=0.5)
        right = rendezvous.connect(address, Peer, actor=root, region=selected.region)
        right.initialized.get(timeout=WAIT)
        client.initialized.get(timeout=WAIT)
        assert client.actor_addrs() == [root.actor_id]
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_connector_asking_for_another_class_is_refused() -> None:
    """A connector naming a class outside the offered mesh's class ancestry is
    refused, and a connector naming the mesh's class then pairs with the same
    accept."""
    # TJ-6/TJ-3: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        peer = procs.spawn("peer", Peer)
        peer.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        client = rendezvous.accept(address, Actor, actor=peer, region=ROOT_CLIENT)
        root = context().actor_instance

        wrong = rendezvous.connect(address, Probe, actor=root, region=peer.region)
        with pytest.raises(ValueError, match="the connector expects .*Probe"):
            wrong.initialized.get(timeout=WAIT)

        right = rendezvous.connect(address, Peer, actor=root, region=peer.region)
        pid = peer.pid.call_one().get(timeout=WAIT)
        assert right.pid.call_one().get(timeout=WAIT) == pid
        client.initialized.get(timeout=WAIT)
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_server_asking_for_another_class_refuses_a_root_client() -> None:
    """A root client offered to an accept that names `Peer` is refused even though
    its region matches. A `Peer` offering its own instance then pairs with the
    same accept, and a call queued before the pairing reaches it."""
    # TJ-6/TJ-3: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        peer = procs.spawn("peer", Peer)
        peer.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        client = rendezvous.accept(address, Peer, actor=peer, region=ROOT_CLIENT)
        queued = client.pid.call_one()

        root = rendezvous.connect(
            address, Peer, actor=context().actor_instance, region=peer.region
        )
        with pytest.raises(ValueError, match="the server expects .*Peer"):
            root.initialized.get(timeout=WAIT)
        with pytest.raises(TimeoutError):
            queued.get(timeout=0.5)

        # An actor on this process's proc offers its own scalar-region instance.
        local = this_proc().spawn("local", Peer)
        local_id = local.connect_back.call_one(address, str(peer.region)).get(
            timeout=WAIT
        )
        assert queued.get(timeout=WAIT) == os.getpid()
        assert [str(addr) for addr in client.actor_addrs()] == [local_id]
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_base_class_matches_a_subclass() -> None:
    """A connector naming `Peer` pairs with an offered `Specialist`, which extends
    `Peer`. The mesh it receives is offered onward as a `Peer`."""
    # TJ-6: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        specialist = procs.spawn("specialist", Specialist)
        specialist.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        rendezvous.accept(address, Actor, actor=specialist, region=ROOT_CLIENT)
        connected = rendezvous.connect(
            address, Peer, actor=context().actor_instance, region=specialist.region
        )
        pid = specialist.pid.call_one().get(timeout=WAIT)
        assert connected.pid.call_one().get(timeout=WAIT) == pid

        # Received as a `Peer`, the mesh is offered onward as a `Peer`: a
        # connector asking for `Specialist` is refused, one asking for `Peer`
        # pairs.
        onward = rendezvous.open()
        rendezvous.accept(onward, Actor, actor=connected, region=ROOT_CLIENT)
        root = context().actor_instance
        narrower = rendezvous.connect(
            onward, Specialist, actor=root, region=specialist.region
        )
        with pytest.raises(ValueError, match="the connector expects .*Specialist"):
            narrower.initialized.get(timeout=WAIT)
        same = rendezvous.connect(onward, Peer, actor=root, region=specialist.region)
        assert same.pid.call_one().get(timeout=WAIT) == pid
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_server_expecting_one_rank_admits_any_single_actor() -> None:
    """A server passing `ONE_RANK` to `accept` admits a root client, an actor
    offering itself from a labeled proc mesh at offset 3, and a one-rank slice
    of a larger mesh. Each arrives as its own actor with the scalar shape, and
    a call queued, or an endpoint saved, before the pairing reaches it."""
    # TJ-2: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 4})
    try:
        peers = procs.spawn("peers", Peer)
        peers.initialized.get(timeout=WAIT)
        pids = list(peers.pid.call().get(timeout=WAIT).values())
        offer = this_proc().spawn("offer", Peer)
        offer.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        root = context().actor_instance

        client = rendezvous.accept(address, Actor, actor=offer, region=ONE_RANK)
        rendezvous.connect(address, Peer, actor=root, region=offer.region)
        client.initialized.get(timeout=WAIT)
        assert client.region == ROOT_CLIENT
        assert client.actor_addrs() == [root.actor_id]

        # Spawned over the sliced procs, so the second actor's own instance
        # has region `3+gpus=1/2`.
        selected = procs.slice(gpus=slice(1, 4, 2)).spawn("selected", Peer)
        selected.initialized.get(timeout=WAIT)
        client = rendezvous.accept(address, Peer, actor=offer, region=ONE_RANK)
        assert client.region == ROOT_CLIENT
        queued = client.pid.call_one()
        saved = client.pid
        own_id = (
            selected.slice(gpus=1)
            .connect_back.call_one(address, str(offer.region))
            .get(timeout=WAIT)
        )
        assert queued.get(timeout=WAIT) == pids[3]
        assert saved.call_one().get(timeout=WAIT) == pids[3]
        assert [str(addr) for addr in client.actor_addrs()] == [own_id]

        one = peers.slice(gpus=2)
        one.initialized.get(timeout=WAIT)
        client = rendezvous.accept(address, Peer, actor=offer, region=ONE_RANK)
        rendezvous.connect(address, Peer, actor=one, region=offer.region)
        assert list(client.pid.call().get(timeout=WAIT).values()) == [pids[2]]
        assert client.region == ROOT_CLIENT
        assert client.actor_addrs() == one.actor_addrs()
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_a_connector_expecting_one_rank_receives_any_single_actor() -> None:
    """A connector passing `ONE_RANK` to `connect` receives an offered root
    client, an actor offering itself from a labeled proc mesh at offset 3, and
    an offered one-rank slice of a larger mesh, each as its own actor with the
    scalar shape."""
    # TJ-2: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 4})
    try:
        peers = procs.spawn("peers", Peer)
        peers.initialized.get(timeout=WAIT)
        pids = list(peers.pid.call().get(timeout=WAIT).values())
        address = rendezvous.open()
        root = context().actor_instance

        # An actor in this process receives the root client. `ONE_RANK`
        # crosses the endpoint.
        local = this_proc().spawn("local", Peer)
        local.initialized.get(timeout=WAIT)
        rendezvous.accept(address, Peer, actor=root, region=ROOT_CLIENT)
        region, addrs = local.receive.call_one(address, ONE_RANK).get(timeout=WAIT)
        assert region == str(ROOT_CLIENT)
        assert addrs == [str(root.actor_id)]

        selected = procs.slice(gpus=slice(1, 4, 2)).spawn("selected", Peer)
        selected.initialized.get(timeout=WAIT)
        own_address, own_id = (
            selected.slice(gpus=1).offer_self.call_one().get(timeout=WAIT)
        )
        connected = rendezvous.connect(own_address, Peer, actor=root, region=ONE_RANK)
        assert connected.region == ROOT_CLIENT
        assert connected.pid.call_one().get(timeout=WAIT) == pids[3]
        assert [str(addr) for addr in connected.actor_addrs()] == [own_id]

        one = peers.slice(gpus=2)
        one.initialized.get(timeout=WAIT)
        rendezvous.accept(address, Actor, actor=one, region=ROOT_CLIENT)
        connected = rendezvous.connect(address, Peer, actor=root, region=ONE_RANK)
        assert list(connected.pid.call().get(timeout=WAIT).values()) == [pids[2]]
        assert connected.region == ROOT_CLIENT
        assert connected.actor_addrs() == one.actor_addrs()
    finally:
        procs.stop().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_one_rank_refuses_two_ranks_and_keeps_the_offer() -> None:
    """A two-rank mesh doesn't satisfy `ONE_RANK` in either direction. Only the
    refused connector fails, and a single actor then pairs with the same
    accept."""
    # TJ-2/TJ-3: see this module's docstring.
    procs = this_host().spawn_procs(per_host={"gpus": 2})
    try:
        peers = procs.spawn("peers", Peer)
        peers.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        root = context().actor_instance

        client = rendezvous.accept(address, Actor, actor=peers, region=ONE_RANK)
        wrong = rendezvous.connect(address, Peer, actor=peers, region=peers.region)
        with pytest.raises(
            ValueError, match="the server expects .* over any one-rank region"
        ):
            wrong.initialized.get(timeout=WAIT)
        with pytest.raises(TimeoutError):
            client.initialized.get(timeout=0.5)
        rendezvous.connect(address, Peer, actor=root, region=peers.region)
        client.initialized.get(timeout=WAIT)
        assert client.actor_addrs() == [root.actor_id]

        client = rendezvous.accept(address, Actor, actor=peers, region=ROOT_CLIENT)
        wrong = rendezvous.connect(address, Peer, actor=root, region=ONE_RANK)
        with pytest.raises(
            ValueError, match="the connector expects .* over any one-rank region"
        ):
            wrong.initialized.get(timeout=WAIT)
        right = rendezvous.connect(address, Peer, actor=root, region=peers.region)
        right.initialized.get(timeout=WAIT)
        client.initialized.get(timeout=WAIT)
        assert client.actor_addrs() == [root.actor_id]
    finally:
        procs.stop().get(timeout=WAIT)


class ActorFailure(BaseException):
    """Raised by an endpoint to fail its actor; an `Exception` would fail only
    the call."""


class Failing(Actor):
    """Fails when asked, to show that supervision reaches a received reference."""

    @endpoint
    def fail(self) -> None:
        raise ActorFailure("failing on request")


@pytest.mark.timeout(120)
def test_a_one_rank_reference_reports_its_actors_failure() -> None:
    """A mesh received through `ONE_RANK` comes without the offered mesh's
    controller, yet a call whose actor fails raises `SupervisionError` instead
    of waiting."""
    # TJ-2: see this module's docstring.
    hooks = RecordingHooks()
    set_client_hooks(hooks)
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        failing = procs.spawn("failing", Failing)
        failing.initialized.get(timeout=WAIT)
        address = rendezvous.open()
        rendezvous.accept(address, Actor, actor=failing, region=ROOT_CLIENT)
        received = rendezvous.connect(
            address, Failing, actor=context().actor_instance, region=ONE_RANK
        )
        received.initialized.get(timeout=WAIT)
        with pytest.raises(SupervisionError):
            received.fail.call_one().get(timeout=WAIT)
    finally:
        procs.stop().get(timeout=WAIT)
        set_client_hooks(None)


@pytest.mark.timeout(120)
def test_a_cancelled_wait_leaves_the_connection_running() -> None:
    """Cancelling a pending wait doesn't stop the pairing; a second waiter sees
    success on the same mesh."""
    # TJ-3: see this module's docstring.
    probe = this_proc().spawn("probe", Probe)
    probe.initialized.get(timeout=WAIT)
    address = rendezvous.open()
    root = context().actor_instance
    # No offer is ready yet, so the request waits at the rendezvous.
    connected = rendezvous.connect(address, Probe, actor=root, region=probe.region)

    async def scenario() -> None:
        # `as_asyncio` registers its observation before it returns.
        first = connected.initialized.as_asyncio()

        async def wait_first() -> None:
            await first

        task = asyncio.create_task(wait_first())
        # Let the task start, so that it is waiting on `first`.
        await asyncio.sleep(0)
        assert not first.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # A task cancelled before it first ran would leave `first` pending.
        assert first.cancelled()

        client = rendezvous.accept(address, Actor, actor=probe, region=ROOT_CLIENT)
        await client.initialized
        assert client.actor_addrs() == [root.actor_id]
        # The second waiter starts only after the server saw the pairing.
        await connected.initialized
        assert await connected.read.call_one() == 0

    asyncio.run(scenario())


@pytest.mark.timeout(120)
def test_connect_returns_before_the_server_answers() -> None:
    """An unanswerable request returns its mesh now and fails its observers later."""
    # TJ-2/TJ-3: see this module's docstring.
    this_proc()  # Bootstrap the caller before measuring connect itself.
    with _owner() as owner:
        _send(owner, "exit")
        owner.process.wait(timeout=WAIT)
        started = time.monotonic()
        probe = _connect(owner, timeout=3.0)
        assert time.monotonic() - started < 1.0, "connect waited for the pairing"
        mesh = cast(ActorMesh, probe)
        assert mesh._shape.region == owner.region
        calls = (probe.read.call_one(), probe.read.call(), probe.read.choose())
        with pytest.raises(TimeoutError):
            probe.initialized.get(timeout=WAIT)
        for call in calls:
            with pytest.raises(TimeoutError):
                call.get(timeout=WAIT)
        with pytest.raises(TimeoutError):
            probe.read.call_one().get(timeout=WAIT)


@pytest.mark.timeout(120)
def test_calls_queued_before_the_pairing_reach_the_offered_actors() -> None:
    """A held server exposes shape but delays ordinary and sliced calls, a pending
    mesh can't be offered, and a received mesh can be offered once initialized."""
    # TJ-2: see this module's docstring.
    with _owner() as owner:
        with _held_owner(owner):
            probe = _connect(owner)
            assert cast(ActorMesh, probe)._shape.region == owner.region
            with pytest.raises(TimeoutError):
                probe.initialized.get(timeout=0.1)
            local = rendezvous.open()
            with pytest.raises(ValueError, match="still being created"):
                rendezvous.accept(local, Actor, actor=probe, region=ROOT_CLIENT)
            update = probe.run.call_one(lambda state: state.set(7))
            read = probe.slice().read.call_one()
            all_ranks = probe.read.call()
            chosen = probe.read.choose()
            for pending in (update, read, all_ranks, chosen):
                with pytest.raises(TimeoutError):
                    pending.get(timeout=0.1)
        probe.initialized.get(timeout=WAIT)
        assert update.get(timeout=WAIT) == 0
        assert read.get(timeout=WAIT) == 7
        assert list(all_ranks.get(timeout=WAIT).values()) == [7]
        assert chosen.get(timeout=WAIT) == 7
        # The now-initialized reference can itself be offered.
        rendezvous.accept(local, Actor, actor=probe, region=ROOT_CLIENT)
        again = rendezvous.connect(
            local, Probe, actor=context().actor_instance, region=owner.region
        )
        assert again.read.call_one().get(timeout=WAIT) == 7
