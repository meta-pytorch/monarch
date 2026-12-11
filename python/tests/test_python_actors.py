# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import _thread
import asyncio
import contextlib
import ctypes
import importlib.resources
import io
import logging
import operator
import os
import pickle
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import warnings
from tempfile import TemporaryDirectory
from types import ModuleType
from typing import Any, Awaitable, cast, Dict, Iterator, NamedTuple, Tuple

import cloudpickle
import monarch.actor
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor.actor import (
    PythonMessage,
    PythonMessageKind,
)
from monarch._rust_bindings.monarch_hyperactor.buffers import Buffer
from monarch._rust_bindings.monarch_hyperactor.handle import _new_handle_pair
from monarch._rust_bindings.monarch_hyperactor.mailbox import (
    DeliveryFailureKind,
    InvalidReferenceReason,
    PortId,
    PortRef,
    TransportFailureReason,
    UndeliverableMessageEnvelope,
    UndeliverableReason,
)
from monarch._rust_bindings.monarch_hyperactor.proc import ActorAddr
from monarch._rust_bindings.monarch_hyperactor.shape import Extent
from monarch._rust_bindings.monarch_hyperactor.testing import (
    _handle_observer_count,
    _post_delivery_failure,
)
from monarch._src.actor import actor_mesh
from monarch._src.actor.actor_mesh import (
    _MeshInterface,
    ActorError,
    ActorMesh,
    Channel,
    context,
    Port,
    RootClientActor,
)
from monarch._src.actor.host_mesh import _spawn_admin, HostMesh, this_host, this_proc
from monarch._src.actor.logging import _pending_flush_tasks
from monarch._src.actor.proc_mesh import get_or_spawn_controller
from monarch._src.job.job import LoginJob, ProcessState
from monarch._src.job.process import ProcessJob
from monarch._src.job.service_identity import new_service_proc_id, service_proc_addr
from monarch.actor import (
    Accumulator,
    Actor,
    attach_to_workers,
    AttachError,
    concurrent_endpoint,
    current_actor_name,
    current_rank,
    current_size,
    endpoint,
    MeshFailure,
    ProcMesh,
)
from monarch.config import configure, configured, parametrize_config
from monarch.tools.config import Config
from monarch.tools.config.workspace import Workspace
from scoped_state import scoped_state
from typing_extensions import assert_type


class Counter(Actor):
    def __init__(self, v: int):
        self.v = v

    @endpoint
    async def incr(self):
        self.v += 1

    @endpoint
    async def value(self) -> int:
        return self.v


class SyncCounter(Actor):
    def __init__(self, c):
        self.c = c

    @endpoint
    def value_sync_endpoint(self) -> int:
        return self.c.value.choose().get()


class Indirect(Actor):
    @endpoint
    async def call_value(self, c: Counter) -> int:
        return await c.value.choose()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_choose():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    v = proc.spawn("counter", Counter, 3)
    i = proc.spawn("indirect", Indirect)
    v.incr.broadcast()
    result = await v.value.choose()

    # Test that Pyre derives the correct type for result (int, not Any)
    assert_type(result, int)
    result2 = await i.call_value.choose(v)

    assert result == result2

    v2 = proc.spawn("sync_counter", SyncCounter, v)
    result3 = await v2.value_sync_endpoint.choose()
    assert_type(result, int)
    assert result2 == result3
    await proc.stop()


@pytest.mark.timeout(60)
async def test_stream():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    v = proc.spawn("counter2", Counter, 3)
    v.incr.broadcast()

    assert 8 == sum([await x for x in v.value.stream()])
    await proc.stop()


class WhoAmI(Actor):
    @endpoint
    def actor_id(self) -> ActorAddr:
        return context().actor_instance.actor_id


@pytest.mark.timeout(60)
def test_mesh_region_and_actor_addrs() -> None:
    """A mesh reports its proc mesh's region and its actors' addresses in rank
    order, and a slice reports only its own ranks' addresses."""
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    try:
        mesh = proc.spawn("whoami", WhoAmI)
        mesh.initialized.get()
        assert mesh.region == proc._region
        addrs = [addr for _, addr in mesh.actor_id.call().get().items()]
        assert mesh.actor_addrs() == addrs

        # A slice knows its region at once, but its native reference, and so
        # its addresses, wait for the slice's own `initialized`.
        second = mesh.slice(gpus=1)
        assert second.region == proc.slice(gpus=1)._region
        with pytest.raises(ValueError):
            second.actor_addrs()
        second.initialized.get()
        assert second.actor_addrs() == [addrs[1]]
    finally:
        proc.stop().get()


class ClassReporter(Actor):
    @endpoint
    def recorded_class(self) -> tuple[bool, str | None]:
        instance = context().actor_instance
        return instance.actor_class is type(self), instance.class_name


@pytest.mark.timeout(60)
def test_instances_record_their_actor_class() -> None:
    """An actor's instance records its class at init, and the root client's
    instance records `RootClientActor`. `class_name` is derived from it."""
    root = context().actor_instance
    assert root.actor_class is RootClientActor
    # Only a class can be recorded.
    with pytest.raises(TypeError):
        # pyrefly: ignore [bad-assignment]
        root.actor_class = 1  # pyright: ignore[reportAttributeAccessIssue]
    assert root.actor_class is RootClientActor
    assert root.class_name == (
        f"{RootClientActor.__module__}.{RootClientActor.__qualname__}"
    )
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        reporter = proc.spawn("reporter", ClassReporter)
        is_its_class, name = reporter.recorded_class.call_one().get()
        assert is_its_class
        assert name == f"{ClassReporter.__module__}.{ClassReporter.__qualname__}"
    finally:
        proc.stop().get()


class WhereAmI(Actor):
    @endpoint
    def own_region(self) -> str:
        return str(context().actor_instance.region)


@pytest.mark.timeout(60)
def test_instance_region_and_mesh_actor_class() -> None:
    """Each actor's instance occupies its own proc's one-rank region, keeping
    the physical offset and stride of a strided spawn, even for a dimension
    named like a Python parameter. The root client's is the scalar region, and
    a mesh reports the class it was spawned with."""
    assert context().actor_instance.region == Extent([], []).region
    procs = this_host().spawn_procs(per_host={"self": 4})
    try:
        mesh = procs.spawn("where", WhereAmI)
        assert mesh.actor_class is WhereAmI
        regions = [region for _, region in mesh.own_region.call().get().items()]
        # A region at offset 0 prints without the `0+` prefix.
        assert regions == ["self=1/1", "1+self=1/1", "2+self=1/1", "3+self=1/1"]

        # The second actor of a strided spawn is physical rank 3, stride 2.
        strided = procs._new_with_shape(
            procs._region.as_shape().select("self", slice(1, 4, 2))
        ).spawn("strided", WhereAmI)
        regions = [region for _, region in strided.own_region.call().get().items()]
        assert regions == ["1+self=1/2", "3+self=1/2"]
    finally:
        procs.stop().get()


@pytest.mark.timeout(60)
def test_building_from_an_interface_or_slicing_does_not_check_again() -> None:
    """A mesh built from a prepared interface, and a slice of it, reuse the
    interface instead of preparing it again, so neither can fail. Their
    endpoints reach the mesh they are given."""
    procs = this_host().spawn_procs(per_host={"gpus": 2})
    try:
        mesh = procs.spawn("prepared", WhoAmI)
        mesh.initialized.get()
        addrs = [addr for _, addr in mesh.actor_id.call().get().items()]
        native = cast(ActorMesh[WhoAmI], mesh)
        interface = _MeshInterface.of(WhoAmI)
        with unittest.mock.patch.object(
            _MeshInterface, "of", side_effect=AssertionError("prepared again")
        ):
            built = cast(
                WhoAmI,
                ActorMesh(interface, "prepared", native._inner, native._shape, None),
            )
            second = built.slice(gpus=1)
        assert built.actor_class is WhoAmI
        assert [addr for _, addr in built.actor_id.call().get().items()] == addrs
        assert second.actor_class is WhoAmI
        assert second.actor_id.call_one().get() == addrs[1]
    finally:
        procs.stop().get()


@pytest.mark.timeout(60)
def test_reserved_fields_are_the_fields_a_mesh_sets() -> None:
    """`ActorMesh._FIELDS` names exactly the attributes `__init__` sets besides
    endpoints, so no endpoint can be attached over a field (SA-5)."""
    mesh = cast(ActorMesh[WhoAmI], this_proc().spawn("fields", WhoAmI))
    endpoints = {endpoint.name for endpoint in mesh._interface.endpoints}
    assert endpoints == {"actor_id"}
    assert set(vars(mesh)) - endpoints == ActorMesh._FIELDS


class FieldNamedEndpoint(Actor):
    """Has an endpoint named like one of a mesh's fields."""

    @endpoint
    def _inner(self) -> None:
        pass


class MethodNamedEndpoint(Actor):
    """Has an endpoint named like one of a mesh's methods."""

    @endpoint
    def _python_actor_mesh(self) -> None:
        pass


class MixedKindEndpoints(Actor):
    """Mixes a sync endpoint with an async one."""

    @endpoint
    def sync_ping(self) -> None:
        pass

    @endpoint
    async def async_ping(self) -> None:
        pass


class UnreadableSignatureEndpoint(Actor):
    """Has an endpoint whose method's `__signature__` isn't a signature."""

    async def _unreadable(self) -> None:
        pass

    _unreadable.__dict__["__signature__"] = "not a signature"
    unreadable = endpoint(_unreadable)


@pytest.mark.parametrize(
    "actor_class,match",
    [
        (int, "must subclass monarch.actor.Actor"),
        (FieldNamedEndpoint, "collides with an endpoint name: attribute=_inner,"),
        (
            MethodNamedEndpoint,
            "collides with an endpoint name: attribute=_python_actor_mesh,",
        ),
        (MixedKindEndpoints, "mixes both async and sync"),
        (
            UnreadableSignatureEndpoint,
            "cannot read the signature of endpoint unreadable",
        ),
    ],
)
def test_preparing_an_interface_checks_the_class(actor_class: type, match: str) -> None:
    """Preparing an interface refuses a class that isn't an actor class, an
    endpoint whose name a mesh already uses, whether a field or a method, an
    endpoint whose signature can't be read, and endpoints of mixed kinds
    (SA-5)."""
    with pytest.raises(ValueError, match=match):
        _MeshInterface.of(actor_class)


def test_preparing_an_interface_requires_a_class() -> None:
    """A non-class raises `TypeError` before endpoint inspection (SA-5)."""
    not_a_class: Any = 42
    with pytest.raises(TypeError, match="expected an actor class, got int"):
        _MeshInterface.of(not_a_class)


class SyncPing(Actor):
    """A sync actor."""

    @endpoint
    def ping(self) -> str:
        return "base"


class AsyncPong(Actor):
    """An async actor."""

    @endpoint
    async def pong(self) -> str:
        return "pong"


class PingRelay(Actor):
    """Calls `ping` on the mesh it is sent."""

    @endpoint
    async def relay(self, target: SyncPing) -> str:
        return await target.ping.call_one()


@pytest.mark.timeout(60)
def test_a_class_valid_only_with_its_body_works_by_value() -> None:
    """A function-local class is sent by value. Cloudpickle builds it from its
    bases before installing its body, so a check made as the class is
    created would see endpoints of mixed kinds: the bases have a sync `ping`
    and an async `pong`, and only the body makes `ping` async. Spawning the
    class, and calling it through its mesh from an actor in another process,
    checks only the complete class (SA-5)."""

    class BodyMakesPingAsync(SyncPing, AsyncPong):
        @endpoint
        async def ping(self) -> str:
            return "body"

    procs = this_host().spawn_procs(per_host={"gpus": 1})
    relay_procs = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        targets = procs.spawn("by_value", BodyMakesPingAsync)
        relay = relay_procs.spawn("relay", PingRelay)
        assert relay.relay.call_one(targets).get() == "body"
    finally:
        relay_procs.stop().get()
        procs.stop().get()


class SlowEcho(Actor):
    @endpoint
    async def echo(self, value: str, delay: float) -> str:
        await asyncio.sleep(delay)
        return value


@pytest.mark.timeout(60)
def test_stream_item_observed_twice_shares_its_reply() -> None:
    """Two readers of one stream item, one an untimed get() on another thread,
    read the same object instead of failing."""
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        echo = proc.spawn("slow_echo_shared", SlowEcho)
        (item,) = list(echo.echo.stream("shared reply", 0.5))
        results: list[str] = []
        first = threading.Thread(target=lambda: results.append(item.get()))
        first.start()
        time.sleep(0.1)
        results.append(item.get(timeout=30))
        first.join(timeout=30)
        assert results == ["shared reply", "shared reply"]
        assert results[0] is results[1]
    finally:
        proc.stop().get()


@pytest.mark.timeout(60)
def test_interrupted_stream_item_get_leaves_its_reply() -> None:
    """Ctrl-C ends a main-thread get() on a stream item but not the item, so a
    later get() reads its reply."""
    assert threading.current_thread() is threading.main_thread()
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        echo = proc.spawn("slow_echo_interrupted", SlowEcho)
        (item,) = list(echo.echo.stream("late reply", 2.0))
        timer = threading.Timer(0.3, _thread.interrupt_main)
        timer.start()
        with pytest.raises(KeyboardInterrupt):
            item.get()
        timer.join()
        assert item.get(timeout=30) == "late reply"
    finally:
        proc.stop().get()


def _decode_off_the_main_thread(error: BaseException, value: object) -> object:
    """Return `value`, but raise `error` on Python's main thread, as a signal
    handler interrupting the decoding there would."""
    if threading.current_thread() is threading.main_thread():
        raise error
    return value


class MainThreadDecodeInterrupted:
    """Unpickles as `value`, except on Python's main thread, where unpickling
    raises KeyboardInterrupt."""

    def __init__(self, value: object) -> None:
        self.value = value

    def __reduce__(self) -> Tuple[Any, Tuple[BaseException, object]]:
        return (_decode_off_the_main_thread, (KeyboardInterrupt(), self.value))


class MainThreadDecodeInterruptedError(Exception):
    """Unpickles as `ValueError("remote failure")`, except on Python's main
    thread, where unpickling raises KeyboardInterrupt."""

    def __reduce__(self) -> Tuple[Any, Tuple[BaseException, object]]:
        return (
            _decode_off_the_main_thread,
            (KeyboardInterrupt(), ValueError("remote failure")),
        )


class DecodeInterrupter(Actor):
    @endpoint
    async def reply(self) -> MainThreadDecodeInterrupted:
        return MainThreadDecodeInterrupted("decoded")

    @endpoint
    async def fail(self) -> None:
        raise MainThreadDecodeInterruptedError()


@pytest.mark.timeout(60)
def test_interrupted_decode_of_a_stream_reply_leaves_it_for_a_later_read() -> None:
    """Ctrl-C landing while a main-thread get() decodes a stream item's reply
    ends that get(), and a later get() reads the reply."""
    assert threading.current_thread() is threading.main_thread()
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        interrupter = proc.spawn("decode_interrupter_reply", DecodeInterrupter)
        (item,) = list(interrupter.reply.stream())
        with pytest.raises(KeyboardInterrupt):
            item.get()
        assert item.get(timeout=30) == "decoded"
    finally:
        proc.stop().get()


@pytest.mark.timeout(60)
def test_interrupted_decode_of_a_stream_exception_leaves_it_for_a_later_read() -> None:
    """Ctrl-C landing while a main-thread get() decodes a stream item's remote
    exception ends that get(), and a later get() raises the exception."""
    assert threading.current_thread() is threading.main_thread()
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    try:
        interrupter = proc.spawn("decode_interrupter_fail", DecodeInterrupter)
        (item,) = list(interrupter.fail.stream())
        with pytest.raises(KeyboardInterrupt):
            item.get()
        with pytest.raises(ActorError) as failure:
            item.get(timeout=30)
        assert isinstance(failure.value.exception, ValueError)
        assert str(failure.value.exception) == "remote failure"
    finally:
        proc.stop().get()


class To(Actor):
    @endpoint
    async def whoami(self):
        return current_actor_name()


class From(Actor):
    @endpoint
    async def fetch(self, to: To):
        return [await x for x in to.whoami.stream()]


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_mesh_passed_to_mesh():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    f = proc.spawn("from", From)
    t = proc.spawn("to", To)
    # Make sure t is initialized before sending to f. Otherwise
    # f might call t.whoami before t.__init__.
    await t.whoami.call()
    all = [y for x in f.fetch.stream(t) for y in await x]
    assert len(all) == 4
    assert all[0] != all[1]
    await proc.stop()


@pytest.mark.timeout(60)
async def test_mesh_passed_to_mesh_on_different_proc_mesh():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    proc2 = this_host().spawn_procs(per_host={"gpus": 2})
    f = proc.spawn("from", From)
    t = proc2.spawn("to", To)
    # Make sure t is initialized before sending to f. Otherwise
    # f might call t.whoami before t.__init__.
    await t.whoami.call()
    all = [y for x in f.fetch.stream(t) for y in await x]
    assert len(all) == 4
    assert all[0] != all[1]
    await proc.stop()
    await proc2.stop()


@pytest.mark.timeout(60)
def test_actor_slicing():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    proc2 = this_host().spawn_procs(per_host={"gpus": 2})

    f = proc.spawn("from", From)
    t = proc2.spawn("to", To)

    assert t.slice(gpus=0).whoami.call().get() != t.slice(gpus=1).whoami.call().get()

    result = [y for x in f.fetch.stream(t.slice(gpus=0)) for y in x.get()]
    assert len(result) == 2

    assert result[0] == result[1]
    proc.stop().get()
    proc2.stop().get()


@pytest.mark.timeout(60)
async def test_aggregate():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    counter = proc.spawn("counter", Counter, 1)
    counter.incr.broadcast()
    acc = Accumulator(counter.value, 0, operator.add)
    r = await acc.accumulate()
    assert r == 4
    await proc.stop()


class RunIt(Actor):
    @endpoint
    async def run(self, fn):
        return fn()

    @endpoint
    async def return_current_rank_str(self):
        return str(current_rank())


@pytest.mark.timeout(60)
async def test_rank_size():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    r = proc.spawn("runit", RunIt)

    acc = Accumulator(r.run, 0, operator.add)

    assert 1 == await acc.accumulate(lambda: current_rank()["gpus"])
    assert 4 == await acc.accumulate(lambda: current_size()["gpus"])
    await proc.stop()


@pytest.mark.timeout(60)
async def test_rank_string():
    per_host = {"hosts": 1, "gpus": 2}
    proc = this_host().spawn_procs(per_host=per_host)
    r = proc.spawn("runit", RunIt)
    vm = await r.return_current_rank_str.call()
    r0 = vm.flatten("r").slice(r=0).item()
    r1 = vm.flatten("r").slice(r=1).item()
    assert r0 == "{'hosts': 0/1, 'gpus': 0/2}"
    assert r1 == "{'hosts': 0/1, 'gpus': 1/2}"
    await proc.stop()


@pytest.mark.timeout(60)
async def test_current_rank_mapping():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    r = proc.spawn("runit", RunIt)

    def lookups():
        rank = current_rank()
        return "hosts" in rank, "gpus" in rank, rank.get("hosts", 0), rank.get("gpus")

    vm = await r.run.call(lookups)
    assert sorted(v for _, v in vm.items()) == [
        (False, True, 0, 0),
        (False, True, 0, 1),
    ]
    await proc.stop()


class SyncActor(Actor):
    @endpoint
    def sync_endpoint(self, a_counter: Counter):
        return a_counter.value.choose().get()

    @endpoint
    def accumulate_sync_endpoint(self, a_counter: Counter) -> int:
        return Accumulator(a_counter.value, 0, operator.add).accumulate().get()


@pytest.mark.timeout(60)
async def test_sync_actor():
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    a = proc.spawn("actor", SyncActor)
    c = proc.spawn("counter", Counter, 5)
    r = await a.sync_endpoint.choose(c)
    assert r == 5
    await proc.stop()


@pytest.mark.timeout(60)
async def test_accumulate_get_works_inside_sync_endpoint() -> None:
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    try:
        actor = proc.spawn("accumulator_sync_actor", SyncActor)
        counter = proc.spawn("accumulator_counter", Counter, 3)
        assert await actor.accumulate_sync_endpoint.choose(counter) == 6
    finally:
        await proc.stop()


@pytest.mark.timeout(60)
def test_sync_actor_sync_client() -> None:
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    a = proc.spawn("actor", SyncActor)
    c = proc.spawn("counter", Counter, 5)
    r = a.sync_endpoint.choose(c).get()
    assert r == 5
    proc.stop().get()


class SyncContextActor(Actor):
    @endpoint
    def observe_sync_context(self, a_counter: Counter) -> Tuple[bool, bool, int]:
        # A sync endpoint runs with no asyncio loop visible on its thread, so
        # get_running_loop() raises and Future.get() blocks without the
        # running-loop warning.
        try:
            asyncio.get_running_loop()
            loop_visible = True
        except RuntimeError:
            loop_visible = False
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            value = a_counter.value.choose().get()
        warned = any(issubclass(w.category, UserWarning) for w in caught)
        return loop_visible, warned, value


@pytest.mark.timeout(60)
async def test_sync_endpoint_has_no_visible_loop_and_get_does_not_warn() -> None:
    """A sync (`def`) endpoint runs without a visible asyncio loop:
    `asyncio.get_running_loop()` raises inside it, and `Future.get()` therefore
    takes the legal blocking path without the "active event loop" warning."""
    proc = this_host().spawn_procs(per_host={"gpus": 1})
    a = proc.spawn("actor", SyncContextActor)
    c = proc.spawn("counter", Counter, 5)
    loop_visible, warned, value = await a.observe_sync_context.choose(c)
    assert loop_visible is False, "a sync endpoint should see no running loop"
    assert warned is False, "Future.get() in a sync endpoint should not warn"
    assert value == 5
    await proc.stop()


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_proc_mesh_size() -> None:
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    assert 2 == proc.size("gpus")
    proc.stop().get()


@pytest.mark.timeout(60)
def test_rank_size_sync() -> None:
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    r = proc.spawn("runit", RunIt)

    acc = Accumulator(r.run, 0, operator.add)
    assert 1 == acc.accumulate(lambda: current_rank()["gpus"]).get()
    assert 4 == acc.accumulate(lambda: current_size()["gpus"]).get()
    proc.stop().get()


@pytest.mark.timeout(60)
def test_accumulate_sync() -> None:
    proc = this_host().spawn_procs(per_host={"gpus": 2})
    counter = proc.spawn("counter", Counter, 1)
    counter.incr.broadcast()
    acc = Accumulator(counter.value, 0, operator.add)
    r = acc.accumulate().get()
    assert r == 4
    proc.stop().get()


class CastToCounter(Actor):
    @endpoint
    def doit(self, c: Counter):
        return list(c.value.call().get())


@pytest.mark.timeout(60)
def test_value_mesh() -> None:
    per_host = {"hosts": 1, "gpus": 2}
    proc = this_host().spawn_procs(per_host=per_host)
    counter = proc.spawn("counter", Counter, 0)
    counter.slice(hosts=0, gpus=1).incr.broadcast()
    x = counter.value.call().get()
    assert 0 == x.item(hosts=0, gpus=0)
    assert 1 == x.item(hosts=0, gpus=1)
    assert 1 == x.slice(hosts=0, gpus=1).item()
    n = proc.spawn("ctc", CastToCounter)
    assert list(x) == n.slice(gpus=0).doit.call_one(counter).get()
    proc.stop().get()


@pytest.mark.timeout(60)
def test_rust_binding_modules_correct() -> None:
    """
    This tests that rust bindings will survive pickling correctly.

    To correctly define a rust binding, either

    (1) Set its module to "monarch._rust_bindings.rust_crate.rust_module",
        and make sure it is registered in monarch_extension/lib.rs
    (2) Set its module to some existing python file, and use @rust_struct to install
        the rust struct in that file and patch in any python extension methods.
    """
    import monarch._rust_bindings as bindings

    def check(module, path):
        for name, value in module.__dict__.items():
            if name.startswith("__"):
                continue
            if isinstance(value, ModuleType):
                check(value, f"{path}.{name}")
            elif hasattr(value, "__module__"):
                value_module = importlib.import_module(value.__module__)
                resolved_value = getattr(value_module, value.__name__)
                assert value is resolved_value

    check(bindings, "monarch._rust_bindings")


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_proc_mesh_liveness() -> None:
    mesh = this_host().spawn_procs(per_host={"gpus": 2})
    counter = mesh.spawn("counter", Counter, 1)
    del mesh
    # Give some time for the mesh to have been shut down.
    # (It only would if there were a bug.)
    time.sleep(0.5)
    counter.value.call().get()


class TLSActor(Actor):
    """An actor that manages thread-local state."""

    def __init__(self):
        self.local = threading.local()
        self.local.value = 0

    @endpoint
    async def increment(self):
        self.local.value += 1

    @endpoint
    async def increment_async(self):
        self.local.value += 1

    @endpoint
    async def get_value(self):
        return self.local.value

    @endpoint
    async def get_async(self):
        return self.local.value


@pytest.mark.timeout(60)
async def test_actor_tls() -> None:
    """Test that thread-local state is respected."""
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    am = pm.spawn("tls", TLSActor)
    await am.increment.call_one()
    await am.increment_async.call_one()
    await am.increment.call_one()
    await am.increment_async.call_one()

    assert 4 == await am.get_value.call_one()
    assert 4 == await am.get_async.call_one()
    await pm.stop()


class TLSActorFullSync(Actor):
    """An actor that manages thread-local state."""

    def __init__(self):
        self.local = threading.local()
        self.local.value = 0

    @endpoint
    def increment(self):
        self.local.value += 1

    @endpoint
    def get_value(self):
        return self.local.value


@pytest.mark.timeout(60)
async def test_actor_tls_full_sync() -> None:
    """Test that thread-local state is respected."""
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    am = pm.spawn("tls", TLSActorFullSync)
    await am.increment.call_one()
    await am.increment.call_one()
    await am.increment.call_one()
    await am.increment.call_one()

    assert 4 == await am.get_value.call_one()
    await pm.stop()


class AsyncActor(Actor):
    def __init__(self):
        self.should_exit = False

    @endpoint
    async def sleep(self) -> None:
        while True and not self.should_exit:
            await asyncio.sleep(1)

    @endpoint
    async def no_more(self) -> None:
        self.should_exit = True


async def awaitit(f):
    return await f


class Printer(Actor):
    def __init__(self) -> None:
        self._logger: logging.Logger = logging.getLogger()

    @endpoint
    async def print(self, content: str) -> None:
        print(f"{content}", flush=True)
        sys.stdout.flush()
        sys.stderr.flush()

    @endpoint
    async def log(self, content: str) -> None:
        self._logger.error(f"{content}")
        for handler in self._logger.handlers:
            handler.flush()
        sys.stdout.flush()
        sys.stderr.flush()

    @endpoint
    async def root_log_level(self) -> int:
        return logging.getLogger().level

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        # Don't throw an error on undeliverable messages. This actor is used in a test for
        # stopping actor meshes, and if we throw an error here then there is a race between
        # the asserted error that the mesh was stopped and the supervision error that a message
        # wasn't delivered.
        self._logger.error(f"Ignoring undeliverable message: {message}")
        return True


class InvalidReferenceTarget(Actor):
    @endpoint
    async def fail(self) -> None:
        context().actor_instance.abort("test failure")

    @endpoint
    async def ping(self) -> str:
        return "pong"


class InvalidReferenceHandler(Actor):
    def __init__(self, host: HostMesh) -> None:
        self.host = host
        self.target_procs = host.spawn_procs(name="invalid_reference_target_proc")
        self.target = self.target_procs.spawn(
            "invalid_reference_target",
            InvalidReferenceTarget,
        )
        self.target.initialized.get()
        self.invalid_reference_reasons: list[str] = []
        self.invalid_reference_handled = asyncio.Event()
        self.target_failed = asyncio.Event()

    @endpoint
    async def call_target(self) -> str:
        return await self.target.ping.call_one()

    @endpoint
    async def fail_target(self) -> None:
        self.target.fail.broadcast()
        await asyncio.wait_for(self.target_failed.wait(), timeout=30)

    @endpoint
    async def restart_target(self) -> None:
        await self.target_procs.stop()
        self.target_procs = self.host.spawn_procs(name="invalid_reference_target_proc")
        self.target = self.target_procs.spawn(
            "invalid_reference_target",
            InvalidReferenceTarget,
        )
        await self.target.initialized

    @concurrent_endpoint
    async def broadcast_to_target(self) -> list[str]:
        self.target.ping.broadcast()
        await asyncio.wait_for(self.invalid_reference_handled.wait(), timeout=5)
        return self.invalid_reference_reasons

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.target_failed.set()
        return True

    def _handle_invalid_reference(
        self,
        message: UndeliverableMessageEnvelope,
    ) -> bool:
        failure = message.root_delivery_failure()
        assert failure is not None
        self.invalid_reference_reasons.append(str(failure.invalid_reference_reason))
        self.invalid_reference_handled.set()
        return True


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_python_actor_can_handle_invalid_reference() -> None:
    host = this_host()
    supervisor_procs = host.spawn_procs(name="invalid_reference_handler_proc")
    supervisor = supervisor_procs.spawn(
        "invalid_reference_handler",
        InvalidReferenceHandler,
        host,
    )

    assert await supervisor.call_target.call_one() == "pong"

    await supervisor.fail_target.call_one()

    assert await supervisor.broadcast_to_target.call_one() == [
        str(InvalidReferenceReason.ActorFailed)
    ]

    await supervisor.restart_target.call_one()

    assert await supervisor.call_target.call_one() == "pong"

    await supervisor_procs.stop()


class RedirectedPaths(NamedTuple):
    """Filesystem paths for captured stdio from redirected_stdio().

    `stdout` is the path to the temporary file holding captured
    stdout.

    `stderr` is the path to the temporary file holding captured
    stderr, or None if stderr capture was disabled.

    """

    stdout: str
    stderr: str | None


@contextlib.contextmanager
def redirected_stdio(capture_stderr: bool = True) -> Iterator[RedirectedPaths]:
    """Temporarily redirect process stdout (and optionally stderr) to
    temp files.

    This is a context manager / generator that:
      * dup()s the original OS-level stdout/stderr FDs,
      * points fd 1 (and optionally fd 2) at temporary files,
      * swaps sys.stdout/sys.stderr to those files,
      * yields the on-disk paths of the capture files, and
      * on exit, flushes/fsyncs, restores the original FDs and
        sys.std*, and closes the temp files.

    It is primarily intended for tests that need to assert on what a
    subprocess or library printed to stdout/stderr at the OS FD level.

    """

    # Save original OS-level FDs
    original_stdout_fd = os.dup(1)
    original_stderr_fd = os.dup(2) if capture_stderr else None

    # Create temp files
    stdout_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
    stdout_path = stdout_file.name

    stderr_file = None
    stderr_path = None
    if capture_stderr:
        stderr_file = tempfile.NamedTemporaryFile(mode="w+", delete=False)
        stderr_path = stderr_file.name

    # Save Python-level streams
    original_sys_stdout = sys.stdout
    original_sys_stderr = sys.stderr

    try:
        # Redirect OS-level stdout
        os.dup2(stdout_file.fileno(), 1)
        sys.stdout = stdout_file

        if capture_stderr and stderr_file is not None:
            os.dup2(stderr_file.fileno(), 2)
            sys.stderr = stderr_file

        # Let the caller run with redirected IO
        yield RedirectedPaths(stdout_path, stderr_path)

    finally:
        # Flush and fsync temp files so contents are visible on disk
        try:
            stdout_file.flush()
            os.fsync(stdout_file.fileno())
        except OSError:
            pass

        if capture_stderr and stderr_file is not None:
            try:
                stderr_file.flush()
                os.fsync(stderr_file.fileno())
            except OSError:
                pass

        # Restore Python-level streams
        sys.stdout = original_sys_stdout
        if capture_stderr:
            sys.stderr = original_sys_stderr

        # Restore OS-level FDs
        try:
            os.dup2(original_stdout_fd, 1)
            os.close(original_stdout_fd)
        except OSError:
            pass

        if capture_stderr and original_stderr_fd is not None:
            try:
                os.dup2(original_stderr_fd, 2)
                os.close(original_stderr_fd)
            except OSError:
                pass

        # Close the temp files
        stdout_file.close()
        if capture_stderr and stderr_file is not None:
            stderr_file.close()

        # Clean up temp files
        try:
            os.unlink(stdout_path)
            if stderr_path:
                os.unlink(stderr_path)
        except OSError:
            pass


@contextlib.contextmanager
def configured_with_redirected_stdio(
    capture_stderr: bool = True,
    **config_overrides: Any,
) -> Iterator[tuple[Dict[str, Any], RedirectedPaths]]:
    """Apply config overrides and capture stdio for the duration of
    the block."""
    with (
        configured(**config_overrides) as config,
        redirected_stdio(capture_stderr) as paths,
    ):
        yield (config, paths)


# oss_skip: pytest keeps complaining about mocking get_ipython module
@pytest.mark.oss_skip
async def test_actor_log_streaming() -> None:
    with configured_with_redirected_stdio(
        capture_stderr=True,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        pm = this_host().spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("printer", Printer)

        # Disable streaming logs to client
        await pm.logging_option(stream_to_client=False, aggregate_window_sec=None)
        await asyncio.sleep(1)

        # These should not be streamed to client initially
        for _ in range(5):
            await am.print.call("no print streaming")
            await am.log.call("no log streaming")
            await asyncio.sleep(1)

        # Enable streaming logs to client
        await pm.logging_option(
            stream_to_client=True,
            aggregate_window_sec=1,
            level=logging.FATAL,
        )
        # Give it some time to reflect
        await asyncio.sleep(1)

        # These should be streamed to client
        for _ in range(5):
            await am.print.call("has print streaming")
            await am.log.call("no log streaming due to level mismatch")
            await asyncio.sleep(1)

        # Enable streaming logs to client
        await pm.logging_option(
            stream_to_client=True,
            aggregate_window_sec=1,
            level=logging.ERROR,
        )
        # Give it some time to reflect
        await asyncio.sleep(1)

        # These should be streamed to client
        for _ in range(5):
            await am.print.call("has print streaming too")
            await am.log.call("has log streaming as level matched")

        await asyncio.sleep(1)

        # Flush to ensure all output is written before reading
        sys.stdout.flush()
        sys.stderr.flush()

        # Read the captured output
        with open(paths.stdout, "r") as f:
            stdout_content = f.read()

        assert paths.stderr is not None
        with open(paths.stderr, "r") as f:
            stderr_content = f.read()

        # Assertions on the captured output
        # Has a leading context so we can distinguish between streamed log and
        # the log directly printed by the child processes as they share the same stdout/stderr
        assert not re.search(
            r"similar log lines.*no print streaming", stdout_content
        ), stdout_content
        assert not re.search(
            r"similar log lines.*no print streaming", stderr_content
        ), stderr_content
        assert not re.search(r"similar log lines.*no log streaming", stdout_content), (
            stdout_content
        )
        assert not re.search(r"similar log lines.*no log streaming", stderr_content), (
            stderr_content
        )
        assert not re.search(
            r"similar log lines.*no log streaming due to level mismatch",
            stdout_content,
        ), stdout_content
        assert not re.search(
            r"similar log lines.*no log streaming due to level mismatch",
            stderr_content,
        ), stderr_content

        assert re.search(r"similar log lines.*has print streaming", stdout_content), (
            stdout_content
        )
        assert not re.search(
            r"similar log lines.*has print streaming", stderr_content
        ), stderr_content
        assert re.search(
            r"similar log lines.*has print streaming too", stdout_content
        ), stdout_content
        assert not re.search(
            r"similar log lines.*has print streaming too", stderr_content
        ), stderr_content
        assert not re.search(
            r"similar log lines.*log streaming as level matched", stdout_content
        ), stdout_content
        assert re.search(
            r"similar log lines.*log streaming as level matched",
            stderr_content,
        ), stderr_content
        await pm.stop()


# oss_skip: (SF) broken in GitHub by D86994420. Passes internally.
@pytest.mark.oss_skip
async def test_logging_option_defaults() -> None:
    with configured_with_redirected_stdio(
        capture_stderr=True,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        pm = this_host().spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("printer", Printer)

        # Actor procs start with the Python root logger at INFO.
        levels = await am.root_log_level.call()
        assert set(levels.values()) == {logging.INFO}, levels

        for _ in range(5):
            await am.print.call("print streaming")
            await am.log.call("log streaming")

        # Wait for > default aggregation window (3 seconds)
        await asyncio.sleep(5)

        # Flush to ensure all output is written before reading
        sys.stdout.flush()
        sys.stderr.flush()

        # Read the captured output
        with open(paths.stdout, "r") as f:
            stdout_content = f.read()

        assert paths.stderr is not None
        with open(paths.stderr, "r") as f:
            stderr_content = f.read()

        # Assertions on the captured output
        assert not re.search(r"similar log lines.*print streaming", stdout_content), (
            stdout_content
        )
        assert re.search(r"print streaming", stdout_content), stdout_content
        assert not re.search(r"similar log lines.*print streaming", stderr_content), (
            stderr_content
        )
        assert not re.search(r"similar log lines.*log streaming", stdout_content), (
            stdout_content
        )
        assert not re.search(r"similar log lines.*log streaming", stderr_content), (
            stderr_content
        )
        await pm.stop()


class MockEvents:
    def __init__(self):
        self.callbacks = {}
        self.registers = 0

    def register(self, event_name, callback):
        if event_name not in self.callbacks:
            self.callbacks[event_name] = []
        self.callbacks[event_name].append(callback)
        self.registers += 1

    def trigger(self, event_name, *args, **kwargs):
        if event_name in self.callbacks:
            for callback in self.callbacks[event_name]:
                callback(*args, **kwargs)


class MockIPython:
    def __init__(self):
        self.events = MockEvents()


# oss_skip: pytest keeps complaining about mocking get_ipython module
@pytest.mark.oss_skip
async def test_flush_called_only_once() -> None:
    """Test that flush is called only once when ending an ipython cell"""
    with configured(
        enable_log_forwarding=True, enable_file_capture=True, tail_log_lines=100
    ):
        mock_ipython = MockIPython()
        with (
            unittest.mock.patch(
                "IPython.get_ipython",
                lambda: mock_ipython,
            ),
            unittest.mock.patch("monarch._src.actor.logging.IN_IPYTHON", True),
            unittest.mock.patch(
                "monarch._src.actor.logging.flush_all_proc_mesh_logs"
            ) as mock_flush,
            unittest.mock.patch(
                "monarch._src.actor.logging._flush_all_proc_mesh_logs_async"
            ) as mock_flush_async,
            unittest.mock.patch(
                "monarch._src.actor.logging.LoggingManager.enable_fd_capture_if_in_ipython",
                return_value=None,
            ),
        ):

            async def _coro() -> None:
                return None

            mock_flush_async.return_value = _coro()

            # Create 2 proc meshes with a large aggregation window
            pm1 = this_host().spawn_procs(per_host={"gpus": 2})
            _ = this_host().spawn_procs(per_host={"gpus": 2})
            # flush not yet called unless post_run_cell
            assert mock_flush.call_count == 0
            assert mock_flush_async.call_count == 0
            assert mock_ipython.events.registers == 0
            await pm1.logging_option(stream_to_client=True, aggregate_window_sec=600)
            assert mock_ipython.events.registers == 1

            # The callback fires inside the test's running asyncio loop, so it
            # schedules the async flush rather than calling the sync one. Drain
            # pending tasks so the scheduled coroutine actually runs.
            mock_ipython.events.trigger("post_run_cell", unittest.mock.MagicMock())
            await asyncio.sleep(0)

            assert mock_flush.call_count == 0
            assert mock_flush_async.call_count == 1
            await pm1.stop()


# oss_skip: pytest keeps complaining about mocking get_ipython module
@pytest.mark.oss_skip
@pytest.mark.timeout(180)
async def test_flush_logs_ipython() -> None:
    """Test that logs are flushed when get_ipython is available and post_run_cell event is triggered."""
    with configured_with_redirected_stdio(
        capture_stderr=False,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        mock_ipython = MockIPython()

        with (
            unittest.mock.patch(
                "IPython.get_ipython",
                lambda: mock_ipython,
            ),
            unittest.mock.patch("monarch._src.actor.logging.IN_IPYTHON", True),
        ):
            spawned_meshes = []
            # Make sure we can register and unregister callbacks
            for _ in range(3):
                pm1 = this_host().spawn_procs(per_host={"gpus": 2})
                pm2 = this_host().spawn_procs(per_host={"gpus": 2})
                spawned_meshes.extend((pm1, pm2))
                am1 = pm1.spawn("printer", Printer)
                am2 = pm2.spawn("printer", Printer)

                # Set aggregation window to ensure logs are buffered
                await pm1.logging_option(
                    stream_to_client=True, aggregate_window_sec=600
                )
                await pm2.logging_option(
                    stream_to_client=True, aggregate_window_sec=600
                )

                # Generate some logs that will be aggregated
                for _ in range(5):
                    await am1.print.call("ipython1 test log")
                    await am2.print.call("ipython2 test log")

                # Trigger the post_run_cell event which should flush logs.
                # Inside an async loop the callback schedules an async flush
                # task rather than blocking, so wait for those tasks to finish
                # before moving on (the next iteration / final assertions rely
                # on the flush actually having happened).
                mock_ipython.events.trigger("post_run_cell", unittest.mock.MagicMock())
                if _pending_flush_tasks:
                    await asyncio.gather(*list(_pending_flush_tasks))

        # We expect to register post_run_cell hook only once per notebook/ipython session
        assert mock_ipython.events.registers == 1
        assert len(mock_ipython.events.callbacks["post_run_cell"]) == 1

        # We triggered post_run_cell three times; in the current
        # implementation that yields three aggregated groups per
        # message type (though the counts may be 10, 10, 8 rather than
        # all 10).
        pattern1 = r"\[\d+ similar log lines\].*ipython1 test log"
        pattern2 = r"\[\d+ similar log lines\].*ipython2 test log"

        # The rust flush task completes via the awaited future, but the
        # aggregated bytes still have to flow through the FD pipe set up by
        # enable_fd_capture_if_in_ipython and the pump thread before they
        # land in the captured temp file. Poll until both patterns appear
        # the expected number of times, with a deadline.
        deadline = time.monotonic() + 10
        stdout_content = ""
        while time.monotonic() < deadline:
            sys.stdout.flush()
            with open(paths.stdout, "r") as f:
                stdout_content = f.read()
            if (
                len(re.findall(pattern1, stdout_content)) >= 3
                and len(re.findall(pattern2, stdout_content)) >= 3
            ):
                break
            await asyncio.sleep(0.5)

        assert len(re.findall(pattern1, stdout_content)) >= 3, stdout_content
        assert len(re.findall(pattern2, stdout_content)) >= 3, stdout_content

        # Stop the proc meshes now that their logs have been collected. Left
        # active, their actor loops survive into interpreter shutdown, where the
        # exit-time reaper may miss one and that thread, force-unwound mid
        # PyO3 call by Py_FinalizeEx, aborts the process (the test passes but
        # the binary exits non-zero).
        for pm in spawned_meshes:
            await pm.stop()


# oss_skip: importlib not pulling resource correctly in git CI, needs to be revisited
@pytest.mark.oss_skip
async def test_flush_logs_fast_exit() -> None:
    """Test that logs are flushed before the program exits.

    This tests that logs are aggregated correctly and flushed with
    fast process termination.

    """

    # We run a subprocess so we can handle the flushed logs at the
    # end. Otherwise, it is hard to restore the original
    # stdout/stderr.
    test_bin = importlib.resources.files(str(__package__)).joinpath("test_bin")
    cmd = [str(test_bin), "flush-logs"]
    # CalledProcessError includes returncode, cmd, stdout, stderr
    # automatically.
    process = subprocess.run(
        cmd, capture_output=True, timeout=60, text=True, check=True
    )

    # See python_actor_test_binary::_flush_logs().
    assert (
        len(
            re.findall(
                r"20 similar log lines.*has print streaming",
                process.stdout,
            )
        )
        == 1
    ), process.stdout


# oss_skip: (SF) broken in GitHub by D86994420. Passes internally.
@pytest.mark.oss_skip
async def test_flush_on_disable_aggregation() -> None:
    """Test that logs are flushed when disabling aggregation.

    This tests the corner case: "Make sure we flush whatever in the aggregators before disabling aggregation."
    """
    with configured_with_redirected_stdio(
        capture_stderr=False,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        pm = this_host().spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("printer", Printer)

        # Set a long aggregation window to ensure logs aren't flushed immediately
        await pm.logging_option(stream_to_client=True, aggregate_window_sec=60)

        # Generate some logs that will be aggregated but not flushed immediately
        for _ in range(5):
            await am.print.call("aggregated log line")
        await asyncio.sleep(1)

        # Now disable aggregation - this should trigger an immediate flush
        await pm.logging_option(stream_to_client=True, aggregate_window_sec=None)

        # Wait a bit to ensure logs are collected
        await asyncio.sleep(1)
        for _ in range(5):
            await am.print.call("single log line")

        # Wait for > default aggregation window (3 secs)
        await asyncio.sleep(5)

        # Flush to ensure all output is written before reading
        sys.stdout.flush()

        # Read the captured output
        with open(paths.stdout, "r") as f:
            stdout_content = f.read()

        # Verify that logs were flushed when aggregation was disabled
        # We should see the aggregated logs in the output
        # 10 = 5 log lines * 2 procs
        assert re.search(
            r"\[10 similar log lines\].*aggregated log line", stdout_content
        ), stdout_content

        # No aggregated single log lines
        assert not re.search(r"similar log lines.*single log line", stdout_content), (
            stdout_content
        )

        # 10 = 5 log lines * 2 procs
        total_single = len(
            re.findall(r"\[[^\]]+\] \[[0-9]+\] single log line", stdout_content)
        )
        assert total_single == 10, (
            f"Expected 10 single log lines, got {total_single} from {stdout_content}"
        )
        await pm.stop()


# oss_skip: same log-forwarding rig as the sibling flush tests (broken in GitHub
# by D86994420; passes internally).
@pytest.mark.oss_skip
async def test_flush_async_drives_flush_on_asyncio_loop() -> None:
    """`LoggingManager.flush_async` must actually drive the flush when awaited on
    an asyncio loop.

    Regression guard: `flush_async` awaits the flush and swallows exceptions.
    An error from its await path could therefore turn flushing into a silent
    no-op. Here we buffer logs under a long aggregation window,
    `await flush_async()` directly on the
    test's asyncio loop, and require the aggregated lines to appear. With the
    silent-no-op bug this assertion fails (the lines stay buffered).
    """
    with configured_with_redirected_stdio(
        capture_stderr=False,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        pm = this_host().spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("printer", Printer)

        # Long window so nothing auto-flushes; only our explicit flush_async can.
        await pm.logging_option(stream_to_client=True, aggregate_window_sec=60)
        for _ in range(5):
            await am.print.call("flush_async driven log line")
        await asyncio.sleep(1)

        # System under test: flush_async on the test's asyncio loop.
        await pm._logging_manager.flush_async()

        await asyncio.sleep(1)
        sys.stdout.flush()
        with open(paths.stdout, "r") as f:
            stdout_content = f.read()

        # 10 = 5 log lines * 2 procs; present only if flush_async actually drove
        # the flush (otherwise still buffered under the 60s window).
        assert re.search(
            r"\[10 similar log lines\].*flush_async driven log line", stdout_content
        ), stdout_content
        await pm.stop()


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_multiple_ongoing_flushes_no_deadlock() -> None:
    """
    The goal is to make sure when a user sends multiple sync flushes, we are not deadlocked.
    Because now a flush call is purely sync, it is very easy to get into a deadlock.
    So we assert the last flush call will not get into such a state.
    """
    with configured(
        enable_log_forwarding=True, enable_file_capture=True, tail_log_lines=100
    ):
        pm = this_host().spawn_procs(per_host={"gpus": 4})
        am = pm.spawn("printer", Printer)

        # Generate some logs that will be aggregated but not flushed immediately
        for _ in range(10):
            await am.print.call("aggregated log line")

        log_mesh = pm._logging_manager._logging_mesh_client
        assert log_mesh is not None
        handles = []
        for _ in range(5):
            # FIXME: the order of handles doesn't necessarily mean the order of flushes due to the async nature.
            await asyncio.sleep(0.1)
            handles.append(log_mesh.flush(context().actor_instance._as_rust()))

        # The last flush should not block
        await handles[-1]
        await pm.stop()


# oss_skip: (SF) broken in GitHub by D86994420. Passes internally.
@pytest.mark.oss_skip
async def test_adjust_aggregation_window() -> None:
    """Test that the flush deadline is updated when the aggregation window is adjusted.

    This tests the corner case: "This can happen if the user has adjusted the aggregation window."
    """
    with configured_with_redirected_stdio(
        capture_stderr=False,
        enable_log_forwarding=True,
        enable_file_capture=True,
        tail_log_lines=100,
    ) as (_, paths):
        pm = this_host().spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("printer", Printer)

        # Set a long aggregation window initially
        await pm.logging_option(stream_to_client=True, aggregate_window_sec=100)

        # Generate some logs that will be aggregated
        for _ in range(3):
            await am.print.call("first batch of logs")
        await asyncio.sleep(1)

        # Now adjust to a shorter window - this should update the flush deadline
        await pm.logging_option(stream_to_client=True, aggregate_window_sec=2)

        # Generate more logs
        for _ in range(3):
            await am.print.call("second batch of logs")

        # Wait for > aggregation window (2 secs)
        await asyncio.sleep(4)

        # Flush to ensure all output is written before reading
        sys.stdout.flush()

        # Read the captured output
        with open(paths.stdout, "r") as f:
            stdout_content = f.read()

        # Verify that logs were flushed when the aggregation window was adjusted
        # We should see both batches of logs in the output
        assert re.search(
            r"\[6 similar log lines\].*first batch of logs", stdout_content
        ), stdout_content

        assert re.search(r"similar log lines.*second batch of logs", stdout_content), (
            stdout_content
        )
        await pm.stop()


class SendAlot(Actor):
    @endpoint
    async def send(self, port: Port[int]):
        for i in range(100):
            port.send(i)


@pytest.mark.timeout(60)
def test_port_as_argument() -> None:
    proc_mesh = this_host().spawn_procs(per_host={"gpus": 1})
    s = proc_mesh.spawn("send_alot", SendAlot)
    send, recv = Channel[int].open()

    s.send.broadcast(send)

    for i in range(100):
        assert i == recv.recv().get()
    proc_mesh.stop().get()


class LsActor(Actor):
    def __init__(self, workspace: str):
        self.workspace = workspace

    @endpoint
    async def ls(self) -> list[str]:
        return os.listdir(self.workspace)


# Workspace sync test - requires rsync server infrastructure.
@pytest.mark.skipif(sys.platform != "linux", reason="linux-only")
async def test_sync_workspace() -> None:
    # create two workspaces: one for local and one for remote
    with (
        tempfile.TemporaryDirectory() as workspace_src,
        tempfile.TemporaryDirectory() as workspace_dst,
        scoped_state(
            ProcessJob({"hosts": 1}, env={"WORKSPACE_DIR": workspace_dst}),
            cached_path=None,
        ) as state,
    ):
        host = state.hosts
        pm = host.spawn_procs(per_host={"gpus": 1})
        code_sync_mesh = host

        config = Config(
            scheduler="slurm",
            workspace=Workspace(dirs={workspace_src: ""}),
        )
        await code_sync_mesh.sync_workspace(
            workspace=config.workspace, auto_reload=True
        )

        # no file in remote workspace initially
        am = pm.spawn("ls", LsActor, workspace_dst)
        for item in list(await am.ls.call()):
            assert len(item[1]) == 0

        # write a file to local workspace
        file_path = os.path.join(workspace_src, "new_file")
        with open(file_path, "w") as f:
            f.write("hello world")
            f.flush()

        # force a sync and it should populate on the dst workspace
        await code_sync_mesh.sync_workspace(config.workspace, auto_reload=True)
        for item in list(await am.ls.call()):
            assert len(item[1]) == 1
            assert item[1][0] == "new_file"
            file_path = os.path.join(workspace_dst, item[1][0])
            with open(file_path, "r") as f:
                assert f.readline() == "hello world"

        await pm.stop()

    # sanity check
    assert "WORKSPACE_DIR" not in os.environ, "test leaves env var side-effects!"


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_proc_mesh_stop_after_actor_mesh_stop() -> None:
    pm = this_host().spawn_procs(per_host={"gpus": 2})
    am = pm.spawn("printer", Printer)
    # Make sure the actor is initialized first, else the stop and init can
    # race and the message becomes undeliverable.
    await am.print.call("hello world")

    await cast(ActorMesh, am).stop()
    await pm.stop()


class PortedActor(Actor):
    @endpoint(explicit_response_port=True)
    def add(self, port: "Port[int]", b: int) -> None:
        port.send(3 + b)

    @endpoint
    def echo(self, value: int) -> int:
        return value


@pytest.mark.timeout(60)
def test_ported_actor():
    """Exercise native direct and Python coroutine response completion."""
    proc_mesh = this_host().spawn_procs(per_host={"gpus": 1})
    a = proc_mesh.spawn("port_actor", PortedActor)
    assert 5 == a.add.call_one(2).get()
    assert 7 == a.echo.call_one(7).get()
    proc_mesh.stop().get()


class SleepActor(Actor):
    @endpoint
    async def sleep(self, t: float) -> None:
        await asyncio.sleep(t)


def test_mesh_len():
    configure(message_delivery_timeout="5s")
    proc_mesh = this_host().spawn_procs(per_host={"gpus": 12})
    s = proc_mesh.spawn("sleep_actor", SleepActor)
    assert 12 == len(s)
    proc_mesh.stop().get()
    time.sleep(5)


@pytest.mark.oss_skip
def test_long_endpoint_completes() -> None:
    """Tests that a mesh with endpoints that take a long time to complete still
    complete and don't hit supervision errors"""
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    sleeper = pm.spawn("sleep", SleepActor)
    # Sleep for 60 seconds and then complete without an exception.
    sleeper.sleep.call(60).get()
    pm.stop().get()


class UndeliverableMessageReceiver(Actor):
    def __init__(self):
        self._messages = asyncio.Queue()

    @endpoint
    async def receive_undeliverable(
        self, sender: str, dest: str, error_msg: str
    ) -> None:
        await self._messages.put((sender, dest, error_msg))

    @concurrent_endpoint
    async def get_messages(self) -> Tuple[str, str, str]:
        return await self._messages.get()


def _send_undeliverable() -> None:
    actor_instance = context().actor_instance
    port_id = PortId(
        actor_id=ActorAddr(addr="local:0", proc_name="bogus", actor_name="bogus"),
        port=1234,
    )
    port_ref = PortRef(port_id)
    buf = Buffer()
    buf.write(b"123")
    port_ref.send(
        actor_instance._as_rust(),
        # pyrefly: ignore [bad-argument-count, bad-argument-type]
        PythonMessage(PythonMessageKind.Result(None), buf.freeze(), []),
    )


class UndeliverableMessageSender(Actor):
    @endpoint
    def send_undeliverable(self) -> None:
        _send_undeliverable()


class UndeliverableMessageSenderWithOverride(UndeliverableMessageSender):
    def __init__(self, receiver: UndeliverableMessageReceiver):
        self._receiver = receiver
        self._actor_id = context().actor_instance.actor_id

    @endpoint
    def send_undeliverable(self) -> None:
        _send_undeliverable()
        # Clear this endpoint's context, so the callback sees this actor's
        # context only if its own dispatch installs it; otherwise `context()`
        # falls back to a root client.
        actor_mesh._context.set(None)

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        # A sync actor runs the callback on its driver thread.
        assert context().actor_instance.actor_id == self._actor_id
        assert threading.current_thread().name == "monarch-actor-driver"
        self._receiver.receive_undeliverable.broadcast(
            str(message.sender()), str(message.dest()), message.error_msg()
        )
        return True


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_undeliverable_message_with_override() -> None:
    proc = this_proc()
    receiver = proc.spawn("undeliverable_receiver", UndeliverableMessageReceiver)
    sender = proc.spawn(
        "undeliverable_sender", UndeliverableMessageSenderWithOverride, receiver
    )
    await sender.send_undeliverable.call()
    sender, dest, error_msg = await receiver.get_messages.call_one()
    assert sender != ""
    assert "bogus" in dest
    assert error_msg is not None


class DeliveryFailureHooks(Actor):
    def __init__(self, receiver: UndeliverableMessageReceiver):
        self._receiver = receiver
        self._witness = ""
        self._report = False

    def _send_failure(self, kind: str, report: bool) -> None:
        self._witness = kind
        self._report = report
        _post_delivery_failure(context().actor_instance._as_rust(), kind, report)

    def _record_failure(self, hook: str, message: UndeliverableMessageEnvelope) -> bool:
        failure = message.root_delivery_failure()
        assert failure is not None
        assert message.has_payload == (not self._report)
        assert failure.target == str(message.dest())
        assert message.sender() == context().actor_instance.actor_id
        if self._witness in ("stopped", "failed", "unbound"):
            assert failure.kind == DeliveryFailureKind.InvalidReference
            assert (
                failure.invalid_reference_reason
                == {
                    "stopped": InvalidReferenceReason.ActorStopped,
                    "failed": InvalidReferenceReason.ActorFailed,
                    "unbound": InvalidReferenceReason.HandlerNotBound,
                }[self._witness]
            )
            assert failure.undeliverable_reason is None
        elif self._witness == "expired":
            assert failure.kind == DeliveryFailureKind.Expired
            assert failure.invalid_reference_reason is None
        elif self._witness == "port_gone":
            assert failure.kind == DeliveryFailureKind.Undeliverable
            assert failure.undeliverable_reason == UndeliverableReason.PortGone
            assert failure.transport_failure_reason is None
        else:
            assert failure.kind == DeliveryFailureKind.Undeliverable
            assert failure.undeliverable_reason == UndeliverableReason.Transport
            assert (
                failure.transport_failure_reason == TransportFailureReason.ChannelClosed
            )
        self._receiver.receive_undeliverable.broadcast(
            str(message.sender()), hook, message.error_msg()
        )
        return True

    def _handle_invalid_reference(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        return self._record_failure("invalid", message)

    def _handle_expired_delivery(
        self, message: UndeliverableMessageEnvelope
    ) -> bool | Awaitable[bool]:
        return self._record_failure("expired", message)

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return self._record_failure("undeliverable", message)


class SyncDeliveryFailureSender(DeliveryFailureHooks):
    @endpoint
    def send_failure(self, kind: str, report: bool) -> None:
        self._send_failure(kind, report)


class AsyncDeliveryFailureSender(DeliveryFailureHooks):
    @endpoint
    async def send_failure(self, kind: str, report: bool) -> None:
        self._send_failure(kind, report)

    async def _handle_invalid_reference(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        await asyncio.sleep(0)
        return self._record_failure("invalid", message)

    async def _handle_expired_delivery(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        await asyncio.sleep(0)
        return self._record_failure("expired", message)


class GenericDeliveryFailureSender(SyncDeliveryFailureSender):
    def _handle_delivery_failure_event(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return self._record_failure("generic", message)


@pytest.mark.parametrize(
    "actor_class",
    [
        SyncDeliveryFailureSender,
        AsyncDeliveryFailureSender,
        GenericDeliveryFailureSender,
    ],
)
@pytest.mark.parametrize("report", [False, True])
@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_delivery_failure_hooks(
    actor_class: type[SyncDeliveryFailureSender] | type[AsyncDeliveryFailureSender],
    report: bool,
) -> None:
    proc = this_proc()
    receiver = proc.spawn("failure_receiver", UndeliverableMessageReceiver)
    sender = proc.spawn("failure_sender", actor_class, receiver)
    for kind, hook in (
        ("stopped", "invalid"),
        ("failed", "invalid"),
        ("unbound", "invalid"),
        ("expired", "expired"),
        ("port_gone", "undeliverable"),
        ("channel_closed", "undeliverable"),
    ):
        await sender.send_failure.call(kind, report)
        _, observed_hook, error = await receiver.get_messages.call_one()
        assert observed_hook == (
            "generic" if actor_class is GenericDeliveryFailureSender else hook
        )
        assert error
    await sender.stop()
    await receiver.stop()


class DecliningDeliveryFailureSender(SyncDeliveryFailureSender):
    def _handle_invalid_reference(self, message: UndeliverableMessageEnvelope) -> bool:
        return False

    def _handle_expired_delivery(self, message: UndeliverableMessageEnvelope) -> bool:
        return False

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return False

    def __cleanup__(self, exc: Exception | None) -> None:
        self._receiver.receive_undeliverable.broadcast("", "cleanup", str(exc))


class DefaultDeliveryFailureSender(Actor):
    def __init__(self, receiver: UndeliverableMessageReceiver):
        self._receiver = receiver

    @endpoint
    def send_failure(self, kind: str, report: bool) -> None:
        _post_delivery_failure(context().actor_instance._as_rust(), kind, report)

    def __cleanup__(self, exc: Exception | None) -> None:
        self._receiver.receive_undeliverable.broadcast("", "cleanup", str(exc))


@pytest.mark.parametrize(
    "actor_class", [DecliningDeliveryFailureSender, DefaultDeliveryFailureSender]
)
@pytest.mark.parametrize(
    "kind,report,error_text",
    [
        ("stopped", False, "actor stopped"),
        ("expired", False, "ttl expired"),
        ("port_gone", True, "port gone"),
        ("channel_closed", True, "channel closed"),
    ],
)
@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_unhandled_delivery_failure_preserves_default(
    actor_class: type[DecliningDeliveryFailureSender]
    | type[DefaultDeliveryFailureSender],
    kind: str,
    report: bool,
    error_text: str,
) -> None:
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = this_proc()
    receiver = proc.spawn("failure_receiver", UndeliverableMessageReceiver)
    sender = proc.spawn("failure_sender", actor_class, receiver)
    await sender.send_failure.call(kind, report)
    _, hook, error = await receiver.get_messages.call_one()
    assert hook == "cleanup"
    assert error_text in error
    await receiver.stop()


class BlockingUndeliverableSender(Actor):
    def __init__(self) -> None:
        self._pending = asyncio.Event()
        self._released = asyncio.Event()
        self._handled: list[str] = []

    @endpoint
    async def send_undeliverable(self) -> None:
        _send_undeliverable()

    @endpoint
    async def wait_pending(self) -> None:
        await self._pending.wait()

    @endpoint
    async def release(self) -> None:
        self._released.set()

    @endpoint
    async def handled(self) -> list[str]:
        return self._handled

    async def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        self._pending.set()
        await self._released.wait()
        self._handled.append(str(message.dest()))
        return True


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_undeliverable_handler_does_not_block_actor() -> None:
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    sender = pm.spawn("undeliverable_sender", BlockingUndeliverableSender)
    await sender.send_undeliverable.call()
    await sender.wait_pending.call()
    # The handler is still waiting, yet the actor keeps handling messages.
    assert await sender.handled.call_one() == []
    await sender.release.call()
    handled: list[str] = []
    for _ in range(100):
        handled = await sender.handled.call_one()
        if handled:
            break
        await asyncio.sleep(0.1)
    assert len(handled) == 1 and "bogus" in handled[0]
    await pm.stop()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_undeliverable_message_without_override() -> None:
    # This test generates a fault that reaches the client. We don't want it to
    # crash.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    sender = pm.spawn("undeliverable_sender", UndeliverableMessageSender)
    await sender.send_undeliverable.call()
    # Wait a few seconds to ensure that the undeliverable message is processed
    # without crashing anything
    await asyncio.sleep(5)
    await pm.stop()


def test_this_and_that():
    proc = this_proc()
    counter = proc.spawn("counter", Counter, 7)
    assert 7 == counter.value.call_one().get()


class ReceptorActor(Actor):
    @endpoint
    def status(self):
        return 1


async def test_things_survive_losing_python_reference() -> None:
    """Test the slice_receptor_mesh function in LOCAL mode, verifying that setup methods are called."""

    pm = this_host().spawn_procs(per_host={"gpus": 1})
    receptor = pm.spawn(
        "receptor",
        ReceptorActor,
    )
    receptor = receptor.slice(gpus=0)

    await receptor.status.call()
    await pm.stop()


class IsInit(Actor):
    @endpoint
    def is_cuda_uninitialized(self) -> bool:
        cuda = ctypes.CDLL("libcuda.so.1")
        CUresult = ctypes.c_int
        cuDeviceGetCount = cuda.cuDeviceGetCount
        cuDeviceGetCount.argtypes = [ctypes.POINTER(ctypes.c_int)]
        cuDeviceGetCount.restype = CUresult
        count = ctypes.c_int()
        result = cuDeviceGetCount(ctypes.byref(count))
        CUDA_ERROR_NOT_INITIALIZED = 3
        return result == CUDA_ERROR_NOT_INITIALIZED


@pytest.mark.oss_skip
def test_cuda_is_not_initialized_in_a_new_proc():
    try:
        ctypes.CDLL("libcuda.so.1")
    except OSError:
        pytest.skip("cannot find cuda")
    proc = this_host().spawn_procs().spawn("is_init", IsInit)
    assert proc.is_cuda_uninitialized.call_one().get()


class SpawningActorFromEndpointActor(Actor):
    def __init__(self, root="None"):
        self._root = root

    @endpoint
    async def return_root(self):
        return self._root

    @endpoint
    async def spawning_from_endpoint(self, name, root, get_or_spawn) -> None:
        await get_or_spawn(name, SpawningActorFromEndpointActor, root=root)


@pytest.mark.timeout(60)
def test_get_or_spawn_controller_inside_actor_endpoint():
    actor_1 = get_or_spawn_controller("actor_1", SpawningActorFromEndpointActor).get()
    actor_1.spawning_from_endpoint.call_one(
        "actor_2", "actor_1", get_or_spawn_controller
    ).get()
    actor_2 = get_or_spawn_controller("actor_2", SpawningActorFromEndpointActor).get()
    # verify that actor_2 was spawned from actor_1 with the correct root
    assert actor_2.return_root.call_one().get() == "actor_1"


class Hello(Actor):
    @endpoint
    def doit(self) -> str:
        return "hello!"


@isolate_in_subprocess
def test_simple_bootstrap():
    with TemporaryDirectory() as d:
        procs = []
        workers = []

        for i in range(4):
            addr = f"ipc://{d}/{i}"
            env = {**os.environ}
            if "FB_XAR_INVOKED_NAME" in os.environ:
                env["PYTHONPATH"] = ":".join(sys.path)
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    f'import sys; from monarch.actor import run_worker_loop_forever; run_worker_loop_forever(address={repr(addr)}, ca="trust_all_connections")',
                ],
                env=env,
            )
            procs.append(proc)
            workers.append(addr)

        # pyrefly: ignore [bad-argument-type]
        hosts = attach_to_workers(ca="trust_all_connections", workers=workers)

        hello = hosts.spawn_procs().spawn("hello", Hello)

        r = hello.doit.call().get()
        for _, v in r.items():
            assert v == "hello!"
        for proc in procs:
            proc.kill()
            proc.wait()


@isolate_in_subprocess
def test_attach_fails_closed_on_unreachable_host():
    """`attach_to_workers(...)` against an unreachable host raises a
    Python exception whose message names the failing host. See HM-* in
    `host_mesh.rs` for the underlying contract."""
    # Shorten the shared pairing deadline so the test doesn't wait out the
    # 60 s default.
    with configured(mesh_attach_config_timeout="500ms"):
        with TemporaryDirectory() as d:
            # An explicit identity skips discovery, so attach reaches
            # pairing.
            service = new_service_proc_id()
            unreachable = service_proc_addr(f"ipc://{d}/never_bound", service)

            hosts = attach_to_workers(ca="trust_all_connections", workers=[unreachable])

            with pytest.raises(Exception) as excinfo:
                hosts.initialized.get()

            msg = str(excinfo.value)

            assert "attach failed: pairing failed during attach" in msg, (
                f"expected attach-time pairing failure shape, got: {msg}"
            )

            # `ipc://...` normalizes to `unix:...` in
            # `ChannelAddr::Display`; match on the stable path
            # component so the assertion isn't tied to scheme spelling.
            expected_path = f"{d}/never_bound"
            assert expected_path in msg, (
                f"unreachable host path must appear in error, got: {msg}"
            )

            # The error is typed: one failure for that host, in the pairing
            # step, which timed out. The text callers read keeps its header
            # and a per-host line starting with the host's channel address, as
            # a configuration failure's line does.
            error = excinfo.value
            assert isinstance(error, AttachError)
            assert isinstance(error, RuntimeError)
            (failure,) = error.failures
            assert failure.phase == "pairing"
            assert failure.timed_out
            assert failure.reason == "no reply from the rendezvous by the deadline"
            # The host keeps the channel address's existing spelling, which
            # dexman's recovery parses from the message. The address is the
            # worker the test named: its service proc at the location dialed.
            assert failure.host == f"unix:{expected_path}"
            assert failure.address == unreachable
            assert "pairing failed during attach on 1 host(s)" in msg
            assert (
                f"\n  - unix:{expected_path}: {unreachable}: "
                "no reply from the rendezvous by the deadline"
            ) in msg

            # It survives pickling, as an endpoint's error does when it reaches
            # the caller, keeping an attribute set before it crossed.
            vars(error)["diagnostic"] = "seen by the test"
            restored = pickle.loads(pickle.dumps(error))
            assert type(restored) is AttachError
            assert str(restored) == msg
            assert restored.failures == error.failures
            assert vars(restored)["diagnostic"] == "seen by the test"


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_attach_failure_replays_to_fresh_readiness_observers() -> None:
    with configured(mesh_attach_config_timeout="500ms"):
        with TemporaryDirectory() as directory:
            # An explicit identity skips discovery, so attach reaches
            # pairing.
            unreachable = service_proc_addr(
                f"ipc://{directory}/never_bound", new_service_proc_id()
            )
            hosts = attach_to_workers(ca="trust_all_connections", workers=[unreachable])

            errors = []
            for _ in range(2):
                with pytest.raises(AttachError) as excinfo:
                    hosts.initialized.get(timeout=10)
                errors.append(excinfo.value)

            assert type(errors[0]) is AttachError
            assert type(errors[1]) is AttachError
            assert str(errors[0]) == str(errors[1])
            assert [f.address for f in errors[0].failures] == [
                f.address for f in errors[1].failures
            ]
            assert errors[0].failures[0].phase == "pairing"
            assert errors[0].failures == errors[1].failures
            message = str(errors[0])
            assert "attach failed: pairing failed during attach" in message
            assert f"{directory}/never_bound" in message


@isolate_in_subprocess
def test_config_propagates_to_host_agent():
    """Verify that configure() overrides reach host agent OS processes
    via the simple bootstrap (attach_to_workers) path.

    Sets mesh_admin_addr on the client, attaches to workers (which
    pushes config to host agents via SetClientConfig), then spawns
    MeshAdminAgent on the caller's local proc. MeshAdminAgent reads
    MESH_ADMIN_ADDR from global config to decide its bind address.
    If the client's config was propagated, it binds to :9999 instead
    of the default :1729.

    This specifically tests the host agent's own process config, NOT
    child procs (which already receive config via ProcSpec/Bootstrap).
    """
    from monarch.config import configure

    # Set a non-default admin address on the client side.
    configure(mesh_admin_addr="[::]:0")

    with TemporaryDirectory() as d:
        procs = []
        workers = []

        for i in range(1):
            addr = f"ipc://{d}/{i}"
            env = {**os.environ}
            if "FB_XAR_INVOKED_NAME" in os.environ:
                env["PYTHONPATH"] = ":".join(sys.path)
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    f'import sys; from monarch.actor import run_worker_loop_forever; run_worker_loop_forever(address={repr(addr)}, ca="trust_all_connections")',
                ],
                env=env,
            )
            procs.append(proc)
            workers.append(addr)

        # pyrefly: ignore [bad-argument-type]
        hosts = attach_to_workers(ca="trust_all_connections", workers=workers)

        # _spawn_admin() spawns MeshAdminAgent on the caller's local
        # proc. The admin agent reads MESH_ADMIN_ADDR from config.
        head = hosts.slice(hosts=0)
        admin_addr, _admin_ref = _spawn_admin([head]).get()

        assert ":1729" not in admin_addr, (
            f"Expected non-default port in admin addr '{admin_addr}', "
            "client config not propagated to host agent process"
        )

        for proc in procs:
            proc.kill()
            proc.wait()


@isolate_in_subprocess
def test_fd_bootstrap():
    """Test that a worker can be started using a pre-opened fd for its listening socket."""
    import socket

    procs = []
    workers = []

    for _i in range(2):
        # Create a TCP socket bound to an ephemeral port.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        fd = sock.fileno()
        env = {**os.environ}
        if "FB_XAR_INVOKED_NAME" in os.environ:
            env["PYTHONPATH"] = ":".join(sys.path)

        # Spawn the worker, passing the fd. The worker will adopt the fd
        # via the tcp://host:fdNNN syntax and serve on it.
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                f"import sys; from monarch.actor import run_worker_loop_forever; "
                f'run_worker_loop_forever(address="tcp://127.0.0.1:fd{fd}", ca="trust_all_connections")',
            ],
            env=env,
            pass_fds=(fd,),
        )
        # Close our copy of the fd — the child owns it now.
        sock.close()
        procs.append(proc)
        # The client connects to the real port, not the fd syntax.
        workers.append(f"tcp://127.0.0.1:{port}")

    # pyrefly: ignore [bad-argument-type]
    hosts = attach_to_workers(ca="trust_all_connections", workers=workers)
    hello = hosts.spawn_procs().spawn("hello", Hello)

    r = hello.doit.call().get()
    for _, v in r.items():
        assert v == "hello!"
    hosts.shutdown().get()
    for proc in procs:
        proc.wait()


@pytest.mark.skipif(sys.platform != "linux", reason="linux-only")
@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_dial_address_differs_from_advertised_address() -> None:
    """A worker that advertises one address while the client dials another,
    as on clusters where a node's /etc/hosts resolves its own name to IPv6 and
    DNS gives peers IPv4, must still serve casts and workspace sync."""
    with tempfile.TemporaryDirectory() as workspace_src:
        procs = []
        workers = []
        workspace_dsts = []
        for _ in range(2):
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            sock.bind(("::", 0))
            port = sock.getsockname()[1]
            fd = sock.fileno()
            workspace_dst = tempfile.mkdtemp()
            workspace_dsts.append(workspace_dst)
            env = {**os.environ, "WORKSPACE_DIR": workspace_dst}
            if "FB_XAR_INVOKED_NAME" in os.environ:
                env["PYTHONPATH"] = ":".join(sys.path)
            address = f"tcp://[::1]:{port}@tcp://[::]:fd{fd}"
            procs.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        "from monarch.actor import run_worker_loop_forever; "
                        f"run_worker_loop_forever(address={address!r}, "
                        'ca="trust_all_connections")',
                    ],
                    env=env,
                    pass_fds=(fd,),
                )
            )
            sock.close()
            workers.append(f"tcp://127.0.0.1:{port}")

        try:
            # pyrefly: ignore [bad-argument-type]
            hosts = attach_to_workers(ca="trust_all_connections", workers=workers)
            hello = hosts.spawn_procs(per_host={"procs": 2}).spawn("hello", Hello)
            replies = await hello.doit.call()
            assert [v for _, v in replies.items()] == ["hello!"] * 4

            with open(os.path.join(workspace_src, "new_file"), "w") as f:
                f.write("hello world")
            await hosts.sync_workspace(Workspace(dirs={workspace_src: ""}))
            for workspace_dst in workspace_dsts:
                assert os.listdir(workspace_dst) == ["new_file"]

            await hosts.shutdown()
        finally:
            for proc in procs:
                proc.kill()
                proc.wait()


class HostMeshActor(Actor):
    @endpoint
    async def this_host(self) -> HostMesh:
        return this_host()


@pytest.mark.timeout(60)
def test_this_host() -> None:
    with scoped_state(ProcessJob({"hosts": 6}), cached_path=None) as state:
        host = state.hosts
        hosts_by_rank = [host.slice(hosts=i) for i in range(6)]
        for r, h in enumerate(hosts_by_rank):
            hy_host = h._hy_host_mesh.get()
            assert hy_host.region.slice().offset == r
            assert len(hy_host.region.slice()) == 1

        proc_mesh_all = host.spawn_procs(per_host={"gpus": 2})
        # Make sure it works with a proc mesh spawned on a sliced host mesh
        proc_mesh_012 = host.slice(hosts=slice(0, 3)).spawn_procs(per_host={"gpus": 2})
        proc_mesh_345 = host.slice(hosts=slice(3, 6)).spawn_procs(per_host={"gpus": 2})

        am_all = proc_mesh_all.spawn("all", HostMeshActor)
        am_012 = proc_mesh_012.spawn("a012", HostMeshActor)
        am_345 = proc_mesh_345.spawn("a345", HostMeshActor)

        expected_hosts_by_rank = [h for h in hosts_by_rank for _ in range(2)]
        assert list(am_all.this_host.call().get().values()) == expected_hosts_by_rank
        assert (
            list(am_012.this_host.call().get().values()) == expected_hosts_by_rank[:6]
        )
        assert (
            list(am_345.this_host.call().get().values()) == expected_hosts_by_rank[6:]
        )

        # Procs 3 and 5 on hosts 1 and 2
        proc_mesh_012 = proc_mesh_012.slice(hosts=slice(1, 3), gpus=1)
        # Procs 6 and 10 on hosts 3 and 5
        proc_mesh_345 = proc_mesh_345.slice(hosts=slice(0, 3, 2), gpus=0)

        am_012 = proc_mesh_012.spawn("a012", HostMeshActor)
        am_345 = proc_mesh_345.spawn("a345", HostMeshActor)

        assert list(am_012.this_host.call().get().values()) == [
            expected_hosts_by_rank[3],
            expected_hosts_by_rank[5],
        ]
        assert list(am_345.this_host.call().get().values()) == [
            expected_hosts_by_rank[6],
            expected_hosts_by_rank[10],
        ]
        proc_mesh_all.stop().get()


class FakeLocalLoginJob(LoginJob):
    """

    Fake it that we are logging in by just making a local process that runs the bootstrap.
    """

    def __init__(self, dir: str):
        super().__init__()
        self._dir = dir

    def _start_host(self, host: str) -> ProcessState:
        env = {**os.environ}
        if "FB_XAR_INVOKED_NAME" in os.environ:
            env["PYTHONPATH"] = ":".join(sys.path)
        addr = f"ipc://{self._dir}/{host}"
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "from monarch.actor import run_worker_loop_forever; "
                f"run_worker_loop_forever(address={addr!r}, "
                'ca="trust_all_connections")',
            ],
            env=env,
            start_new_session=True,
        )
        return ProcessState(proc.pid, addr)


@isolate_in_subprocess
def test_login_job():
    with TemporaryDirectory() as temp_dir:
        j = FakeLocalLoginJob(temp_dir)
        j.add_mesh("hosts", ["fake", "hosts"])
        state = j.state(cached_path=None)

        hello = state.hosts.spawn_procs().spawn("hello", Hello)
        r = hello.doit.call().get()
        for _, v in r.items():
            assert v == "hello!"

        j.kill()


_global_foo = None


def setup_with_spawn() -> None:
    global _global_foo
    proc = this_proc()
    # Doesn't matter which actor is spawned, just make sure it persists.
    _global_foo = proc.spawn("foo", Counter, 0)
    _global_foo.incr.call().get()
    # Spawn one that dies to make sure it doesn't cause any issues.
    bar = proc.spawn("bar", Counter, 0)
    bar.incr.call().get()


async def async_setup_with_spawn() -> None:
    global _global_foo
    proc = this_proc()
    # Doesn't matter which actor is spawned, just make sure it persists.
    _global_foo = proc.spawn("foo", Counter, 0)
    await _global_foo.incr.call()
    # Spawn one that dies to make sure it doesn't cause any issues.
    bar = proc.spawn("bar", Counter, 0)
    await bar.incr.call()


# oss_skip: passes internally but fails on CI with "ValueError: error spawning proc mesh: statuses: Timeout(30.000905376s)=0..1"
@pytest.mark.oss_skip
def test_setup() -> None:
    procs = this_host().spawn_procs(bootstrap=setup_with_spawn)
    counter = procs.spawn("counter", Counter, 0)
    counter.incr.call().get()
    # Make sure no errors occur in the meantime
    time.sleep(10)
    procs.stop().get()


# oss_skip: passes internally but fails on CI with "ValueError: error spawning proc mesh: statuses: Timeout(30.000905376s)=0..1"
@pytest.mark.oss_skip
def test_setup_async() -> None:
    procs = this_host().spawn_procs(bootstrap=async_setup_with_spawn)
    counter = procs.spawn("counter", Counter, 0)
    counter.incr.call().get()
    # Make sure no errors occur in the meantime
    time.sleep(10)
    procs.stop().get()


class CaptureLogs:
    def __init__(self):
        log_stream = io.StringIO()
        handler = logging.StreamHandler(log_stream)
        handler.setFormatter(logging.Formatter("%(message)s"))

        logger = logging.getLogger("capture")
        logger.setLevel(logging.INFO)
        logger.addHandler(handler)

        self.log_stream = log_stream
        self.logger = logger

    @property
    def contents(self) -> str:
        return self.log_stream.getvalue()


class Named(Actor):
    @endpoint
    def report(self) -> Any:
        logs = CaptureLogs()
        logs.logger.error("HUH")
        assert "test_python_actors.Named the_name{'f': 0/2}>" in logs.contents

        return context().actor_instance.creator, str(context().actor_instance)


@isolate_in_subprocess
def test_instance_name():
    cr, result = (
        this_host()
        .spawn_procs(per_host={"f": 2})
        .spawn("the_name", Named)
        .slice(f=0)
        .report.call_one()
        .get()
    )
    assert "test_python_actors.Named the_name{'f': 0/2}>" in result
    assert result.startswith("<root>.<")
    assert cr.name == "root"
    assert str(cr) == "<root>"
    assert str(context().actor_instance) == "<root>"

    logs = CaptureLogs()
    logs.logger.error("HUH")
    assert "actor=<root>" in logs.contents
    try:
        # pyrefly: ignore [bad-assignment]
        monarch.actor.config.prefix_python_logs_with_actor = False
        logs = CaptureLogs()
        logs.logger.error("HUH")
        assert "actor=" not in logs.contents
    finally:
        monarch.actor.config.prefix_python_logs_with_actor = True


class ActorWithCleanup(Actor):
    def __init__(self, counter: Counter) -> None:
        self.counter = counter

    @endpoint
    def check(self) -> None:
        pass

    def __cleanup__(self, exc: Exception | None):
        self.logger.info(f"Calling __cleanup__ on {self}, {exc=}")
        self.counter.incr.call_one().get()


class ActorWithAsyncCleanup(Actor):
    def __init__(self, counter: Counter) -> None:
        self.counter = counter

    @endpoint
    async def check(self) -> None:
        pass

    # Cleanup should match the async-ness of the other endpoints
    # to exercise the async `__cleanup__` dispatch path.
    async def __cleanup__(self, exc: Exception | None):  # type: ignore[override]
        self.logger.info(f"Calling __cleanup__ on {self}, {exc=}")
        await self.counter.incr.call_one()


@isolate_in_subprocess
def test_cleanup():
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    counter = procs.spawn("counter", Counter, 0)
    cleanup = procs.spawn("cleanup", ActorWithCleanup, counter)
    # Call an endpoint to ensure it is constructed.
    cleanup.check.call_one().get()
    cast(ActorMesh[ActorWithCleanup], cleanup).stop().get()
    assert counter.value.call_one().get() == 1
    procs.stop().get()


@isolate_in_subprocess
def test_cleanup_async():
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    counter = procs.spawn("counter", Counter, 0)
    cleanup = procs.spawn("cleanup", ActorWithCleanup, counter)
    # Call an endpoint to ensure it is constructed.
    cleanup.check.call_one().get()
    cast(ActorMesh[ActorWithCleanup], cleanup).stop().get()
    assert counter.value.call_one().get() == 1
    procs.stop().get()


class ActorWithSlowCleanup(Actor):
    def __init__(self, counter: Counter) -> None:
        self.counter = counter

    @endpoint
    def check(self) -> None:
        pass

    def __cleanup__(self, exc: Exception | None) -> None:
        # Long enough to outlast the idle window that ordinary teardown gives
        # an actor's children.
        time.sleep(1.0)
        self.counter.incr.call_one().get()


@parametrize_config(use_direct_spawn={False, True})
@isolate_in_subprocess
def test_proc_stop_runs_actor_cleanup() -> None:
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    counter = procs.spawn("counter", Counter, 0)
    stopped_procs = this_host().spawn_procs(per_host={"gpus": 1})
    actor = stopped_procs.spawn("slow_cleanup", ActorWithSlowCleanup, counter)
    actor.check.call_one().get()
    # Stopping only the proc mesh must still let its actors finish cleanup
    # before the procs exit.
    stopped_procs.stop().get()
    assert counter.value.call_one().get() == 1
    procs.stop().get()


class WrapperActor(Actor):
    """Just spawns an actor and does nothing with it."""

    def __init__(self, procs: ProcMesh, counter: Counter) -> None:
        # Ensure both the proc mesh and actor mesh owned by this actor are
        # cleaned up, and that there's no race between the two.
        self.procs = this_host().spawn_procs()
        # Also test that when spawning actors on a foreign proc mesh, the actors
        # are cleaned up even though the client is still alive.
        self.mesh_on_passed_procs = procs.spawn(
            "inner_passed", ActorWithCleanup, counter
        )
        self.mesh_on_owned_procs = self.procs.spawn(
            "inner_owned", ActorWithCleanup, counter
        )

    @endpoint
    def check(self) -> None:
        self.mesh_on_passed_procs.check.call().get()
        self.mesh_on_owned_procs.check.call().get()

    # Note that there is no __cleanup__ defined, the inner mesh should be
    # automatically stopped without needing to define one.


@isolate_in_subprocess
def test_recursive_stop():
    """Tests that if A owns B, and A is stopped, B is also stopped. Cleanup
    actors are used because we can observe a side effect of them stopping"""
    procs = this_host().spawn_procs(per_host={"gpus": 1})
    counter = procs.spawn("counter", Counter, 0)
    wrapper = procs.spawn("wrapper", WrapperActor, procs, counter)
    # Call an endpoint to ensure it is constructed.
    wrapper.check.call_one().get()
    # Calling stop on WrapperActor should also stop its owned ActorWithCleanup.
    cast(ActorMesh[WrapperActor], wrapper).stop().get()
    # The incr messages in the cleanups have no sequencing guarantee with when
    # stop is complete, nor with any further messages sent from this client.
    # So we need to make sure there is time for both messages to be processed.
    time.sleep(10)
    # Two increments to the counter: one for the actors on the owned proc mesh,
    # and one for the actors on the passed-in proc mesh.
    assert counter.value.call_one().get() == 2
    procs.stop().get()


class _StoreActor(Actor):
    def __init__(self):
        self._store = {}

    @endpoint
    def put(self, key, value):
        self._store[key] = value

    @endpoint
    def get(self, key):
        return self._store[key]


class _UnpickledPmMyActor(Actor):
    @endpoint
    def register_pm(self, proc_mesh):
        self.pm = proc_mesh

    @endpoint
    def spawn_and_get_from_store(self, actor_cls, key):
        child_actor = self.pm.spawn("child_actor", actor_cls)
        return child_actor.get_from_store.call_one(key).get()


class _UnpickledPmChildActor(Actor):
    @endpoint
    def get_from_store(self, key):
        return (
            get_or_spawn_controller("store", _StoreActor).get().get.call_one(key).get()
        )


@isolate_in_subprocess
def test_get_or_spawn_controller_on_unpickled_proc_mesh():
    pm = this_host().spawn_procs(per_host={"procs": 1})
    my_actor = pm.spawn("my_actor", _UnpickledPmMyActor)

    store = get_or_spawn_controller("store", _StoreActor).get()
    store.put.call_one("a", 1).get()

    child_pm = this_host().spawn_procs(per_host={"procs": 1})
    my_actor.register_pm.call(child_pm).get()
    assert (
        my_actor.spawn_and_get_from_store.call_one(_UnpickledPmChildActor, "a").get()
        == 1
    )
    # TODO: pm.stop() / child_pm.stop() cause a non-deterministic crash.
    # See test_errors_propagated in test_actor_error.py for details.
    # pm.stop().get()
    # child_pm.stop().get()


class RunForeverOnInitActor(Actor):
    """Actor whose __init__ never returns."""

    def __init__(self, pm: ProcMesh, send: Port):
        counter = pm.spawn("counter_from_init", Counter, 42)
        send.send(counter)
        threading.Event().wait()

    @endpoint
    async def unreachable(self) -> None:
        pass


class SlowInitActor(Actor):
    def __init__(self, delay: float, started: Port):
        started.send(None)
        time.sleep(delay)

    @endpoint
    async def ping(self) -> str:
        return "pong"


class MeshHolderActor(Actor):
    def __init__(self, mesh: "ActorMesh[SlowInitActor]"):
        self.mesh = mesh

    @endpoint
    async def ping(self) -> str:
        return "holder ready"


@parametrize_config(use_direct_spawn={True})
@pytest.mark.timeout(60)
async def test_actor_mesh_initialized_only_waits_for_routability() -> None:
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    started_send, started_recv = Channel[None].open()
    actor = pm.spawn("slow_init", SlowInitActor, 15.0, started_send)
    holder = pm.spawn("mesh_holder", MeshHolderActor, actor)

    await started_recv.recv()
    await asyncio.wait_for(actor.initialized, timeout=5)
    await asyncio.wait_for(holder.initialized, timeout=5)
    assert await holder.ping.call_one() == "holder ready"
    assert await actor.ping.call_one() == "pong"
    await pm.stop()


@pytest.mark.timeout(60)
async def test_run_forever_on_init():
    """Test that an actor whose __init__ never returns still allows
    initialization side effects to propagate."""
    pm = this_host().spawn_procs(per_host={"gpus": 1})
    # Fake type, actually ActorMesh[Counter], but necessary for type-checking.
    send, recv = Channel[Counter].open()
    forever = pm.spawn("forever", RunForeverOnInitActor, pm, send)
    counter = await recv.recv()
    assert await counter.value.call_one() == 42
    await cast(ActorMesh, forever).stop()


@pytest.mark.timeout(60)
def test_raw_actor_mesh_pickle_blocks_on_proc_mesh_init() -> None:
    proc_mesh = this_host().spawn_procs(name="test_proc")
    actor_mesh = proc_mesh.spawn("test", Hello)
    cast(ActorMesh, actor_mesh)._inner.initialized().get(timeout=30)
    hy_proc_mesh = proc_mesh._proc_mesh.get(timeout=30)
    # Only the parent proc mesh is pending. Actor initialization has finished,
    # so its waiter cannot be mistaken for the pickle's native get() below.
    proc_mesh._proc_mesh, complete_proc_mesh = _new_handle_pair()
    assert proc_mesh._proc_mesh.poll() is None
    assert _handle_observer_count(complete_proc_mesh) == 1
    pickle_returned = threading.Event()
    wait_seen = threading.Event()

    def complete_after_wait() -> None:
        try:
            deadline = time.monotonic() + 10
            while not pickle_returned.is_set() and time.monotonic() < deadline:
                if _handle_observer_count(complete_proc_mesh) == 2:
                    wait_seen.set()
                    break
                pickle_returned.wait(0.001)
        finally:
            # Release after a failed handshake too, so pickle and cleanup finish.
            complete_proc_mesh.set_result(hy_proc_mesh)

    completer_thread = threading.Thread(target=complete_after_wait)
    completer_thread.start()
    try:
        blob = cloudpickle.dumps(actor_mesh)
        assert wait_seen.is_set(), "pickle returned without registering its native wait"
        assert isinstance(cloudpickle.loads(blob), ActorMesh)
    finally:
        pickle_returned.set()
        completer_thread.join(timeout=15)
        assert not completer_thread.is_alive(), "pickle completer did not exit"
        proc_mesh.stop().get(timeout=30)
    assert proc_mesh._proc_mesh.poll() is not None


_GRACEFUL_SHUTDOWN_WORKER = """\
import sys
import time
import monarch.actor
from monarch.actor import Actor, endpoint, this_host

collected_faults = []

def collecting_hook(failure):
    collected_faults.append(failure.report())

monarch.actor.unhandled_fault_hook = collecting_hook

class TestActor(Actor):
    @endpoint
    def hello(self):
        return "hello"

proc = this_host().spawn_procs({"gpus": 1})
actor = proc.spawn("test", TestActor)
assert actor.hello.call_one().get() == "hello"
proc.stop().get()
time.sleep(5)
if collected_faults:
    print(f"FAIL: {len(collected_faults)} faults", file=sys.stderr, flush=True)
    sys.exit(1)
print("OK: 0 faults", flush=True)
"""


@pytest.mark.timeout(60)
def test_graceful_shutdown_no_unacked_messages() -> None:
    """Stopping a proc mesh should not leave unacknowledged messages."""
    env = os.environ.copy()
    env["HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT"] = "2s"
    if "FB_XAR_INVOKED_NAME" in os.environ:
        pytest.skip("fbcode subprocess doesn't work right...")
    result = subprocess.run(
        [sys.executable, "-c", _GRACEFUL_SHUTDOWN_WORKER],
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print(f"stdout:\n{result.stdout}")
        print(f"stderr:\n{result.stderr}")
    assert result.returncode == 0, (
        f"Worker exited with code {result.returncode}.\nstderr: {result.stderr[-2000:]}"
    )
    assert "OK: 0 faults" in result.stdout


class ObjectWithFinalizer:
    """Object whose __del__ writes a marker file"""

    def __init__(self, path: str) -> None:
        # This is bad etiquette, but "open" doesn't exist at interpreter finalization
        # time. So we have to open it prematurely.
        self._file = open(path, "w")

    def __del__(self) -> None:
        self._file.write("finalized")
        self._file.close()


# Only used in a proc for test_del_runs_on_proc_mesh_stop.
_finalizer_sentinel: ObjectWithFinalizer | None = None


class CleanupMarkerActor(Actor):
    """Actor that stashes a ObjectWithFinalizer in a module global to ensure
    the Python process is finalized on monarch procs."""

    def __init__(self, path: str) -> None:
        # Store the sentinel in a module-level global so it outlives
        # the actor and is only collected during interpreter finalization.
        global _finalizer_sentinel
        _finalizer_sentinel = ObjectWithFinalizer(path)
        print(f"Assigned {_finalizer_sentinel} to module global")

    @endpoint
    def getpid(self) -> int:
        return os.getpid()


def is_process_running(pid: int) -> bool:
    """Check if a process with the given PID is still running."""
    try:
        os.kill(pid, 0)  # Signal 0 doesn't kill, just checks if process exists
        return True
    except OSError:
        return False


@pytest.mark.timeout(120)
@parametrize_config(use_direct_spawn={False, True})
async def test_del_runs_on_proc_mesh_stop() -> None:
    """__del__ on a module global should fire via Py_FinalizeEx when the proc exits."""
    marker = tempfile.NamedTemporaryFile(delete=False, suffix=".txt")
    marker_path = marker.name
    marker.write(b"not finalized")
    marker.close()

    pm = this_host().spawn_procs(per_host={"gpus": 1})
    am = pm.spawn("cleanup", CleanupMarkerActor, marker_path)
    pids = await am.getpid.call()
    pids = [pid for _, pid in pids]
    assert os.getpid() not in pids, "ensure the processes are separate"
    # Stop the proc mesh, which should stop the proc the actor is running on.
    await pm.stop()
    # Make sure the PID is gone before checking the file, in case there was
    # a delay.
    while any(is_process_running(pid) for pid in pids):
        await asyncio.sleep(5)

    with open(marker_path) as f:
        assert f.read() == "finalized", (
            f"file {marker_path} should have contents 'finalized' if the finalizers were run"
        )
    os.unlink(marker_path)
