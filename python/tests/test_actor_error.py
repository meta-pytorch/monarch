# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import asyncio
import ctypes
import datetime
import importlib.resources
import io
import multiprocessing
import os
import pickle
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
import warnings
from typing import Callable, cast, IO, Optional
from unittest.mock import AsyncMock, MagicMock, patch, PropertyMock

import monarch.actor
import psutil
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_extension.panic import panicking_function
from monarch._rust_bindings.monarch_hyperactor.actor import DroppingPort
from monarch._rust_bindings.monarch_hyperactor.actor_mesh import hold_gil_for_test
from monarch._rust_bindings.monarch_hyperactor.mailbox import (
    UndeliverableMessageEnvelope,
)
from monarch._rust_bindings.monarch_hyperactor.proc import ActorAddr
from monarch._src.actor import actor_mesh as actor_mesh_mod, proc_mesh as proc_mesh_mod
from monarch._src.actor.actor_mesh import (
    _actor_kind,
    ActorKind,
    ActorMesh,
    context,
    current_rank,
)
from monarch._src.actor.host_mesh import HostMesh, this_host
from monarch._src.actor.pickle import dump, torch_dump
from monarch._src.actor.proc_launcher import ProcLauncher
from monarch._src.actor.proc_mesh import ProcMesh
from monarch.actor import (
    Actor,
    ActorError,
    ActorFailedError,
    ActorGoneError,
    ActorStoppedError,
    ActorUnreachableError,
    ClientHooks,
    concurrent_endpoint,
    endpoint,
    get_or_spawn_controller,
    MeshFailure,
    Port,
    ProcessExitedError,
    RemoteException,
    set_client_hooks,
    SupervisionError,
    SupervisionHandlerError,
)
from monarch.config import configured, get_global_config, parametrize_config


class ExceptionActor(Actor):
    def __init__(self, except_on_init=False) -> None:
        if except_on_init:
            raise Exception("This is an exception from __init__")
        pass

    @endpoint
    async def noop(self) -> None:
        pass

    @endpoint
    async def raise_exception(self) -> None:
        raise Exception("This is a test exception")

    @endpoint
    async def print_value(self, value) -> None:
        """Endpoint that takes a value and prints it."""
        print(f"Value received: {value}")
        return value


class ExceptionActorSync(Actor):
    def __init__(self, except_on_init=False) -> None:
        if except_on_init:
            raise Exception("This is an exception from __init__")
        pass

    @endpoint
    def raise_exception(self) -> None:
        raise Exception("This is a test exception")

    @endpoint
    def noop(self) -> None:
        pass


class NestedExceptionActor(Actor):
    @endpoint
    async def raise_exception_with_context(self) -> None:
        try:
            raise Exception("Inner exception")
        except Exception:
            # Don't use from here to set __context__ instead of __cause__
            raise Exception("Outer exception")

    @endpoint
    async def raise_exception_with_cause(self) -> None:
        try:
            raise Exception("Inner exception")
        except Exception as e:
            # Use from here to set __cause__ instead of __context__
            raise Exception("Outer exception") from e


class BrokenPickleClass:
    """A class that can be configured to raise exceptions during pickling/unpickling."""

    def __init__(
        self,
        raise_on_getstate=False,
        raise_on_setstate=False,
        exception_message="Pickle error",
    ):
        self.raise_on_getstate = raise_on_getstate
        self.raise_on_setstate = raise_on_setstate
        self.exception_message = exception_message
        self.value = "test_value"

    def __getstate__(self):
        """Called when pickling the object."""
        if self.raise_on_getstate:
            raise RuntimeError(f"__getstate__ error: {self.exception_message}")
        return {
            "raise_on_getstate": self.raise_on_getstate,
            "raise_on_setstate": self.raise_on_setstate,
            "exception_message": self.exception_message,
            "value": self.value,
        }

    def __setstate__(self, state):
        """Called when unpickling the object."""
        if state.get("raise_on_setstate", False):
            raise RuntimeError(
                f"__setstate__ error: {state.get('exception_message', 'Unpickle error')}"
            )
        self.__dict__.update(state)


def spawn_procs_on_fake_host(per_host: dict[str, int]) -> ProcMesh:
    return this_host().spawn_procs(per_host)


def spawn_procs_on_this_host(per_host: dict[str, int]) -> ProcMesh:
    return this_host().spawn_procs(per_host)


class MixedEndpointActor(Actor):
    @endpoint
    async def an_async_endpoint(self) -> None:
        pass

    @endpoint
    def a_sync_endpoint(self) -> None:
        pass


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_actor_mixing_sync_and_async_endpoints_is_rejected_at_spawn() -> None:
    """An actor declaring both a sync (`def`) and an async (`async def`) endpoint
    is rejected at spawn: `_actor_kind` raises `ValueError` synchronously,
    before the native spawn. This pins the all-sync-or-all-async invariant the
    runtime relies on (SA-5)."""
    proc = spawn_procs_on_this_host({"gpus": 1})
    with pytest.raises(ValueError, match="mixes both async and sync"):
        proc.spawn("mixed_actor", MixedEndpointActor)

    await proc.stop()


class SyncPingActor(Actor):
    @endpoint
    def ping(self) -> int:
        return 1


class SyncActorWithAsyncSupervise(Actor):
    @endpoint
    def ping(self) -> int:
        return 1

    async def __supervise__(self, failure: MeshFailure) -> bool:
        return True


class SyncActorWithAsyncUndeliverable(Actor):
    @endpoint
    def ping(self) -> int:
        return 1

    async def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return True


class SyncActorWithAsyncDeliveryFailure(SyncPingActor):
    async def _handle_delivery_failure_event(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return True


class SyncActorWithAsyncInvalidReference(SyncPingActor):
    async def _handle_invalid_reference(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return True


class SyncActorWithAsyncExpiredDelivery(SyncPingActor):
    async def _handle_expired_delivery(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        return True


class SyncActorWithAsyncCleanup(Actor):
    @endpoint
    def ping(self) -> int:
        return 1

    async def __cleanup__(self, exc: Exception | None) -> None:
        pass


class AsyncActorWithSyncCleanup(Actor):
    @endpoint
    async def ping(self) -> int:
        return 1

    def __cleanup__(self, exc: Exception | None) -> None:
        pass


class AsyncActorWithSyncSupervise(Actor):
    @endpoint
    async def ping(self) -> int:
        return 1

    def __supervise__(self, failure: MeshFailure) -> bool:
        return True


class NoEndpointActorWithSyncSupervise(Actor):
    def __supervise__(self, failure: MeshFailure) -> bool:
        return True


class ActorWithInnerEndpoint(Actor):
    """Has an endpoint named like the mesh field `_inner`."""

    @endpoint
    async def _inner(self) -> None:
        pass


class LauncherWithInnerEndpoint(ProcLauncher):
    """A launcher with an endpoint named like the mesh field `_inner`."""

    @endpoint
    async def _inner(self) -> None:
        pass


def test_actor_kind() -> None:
    """SA-5: an actor is sync only when it has at least one endpoint and every
    endpoint is a plain `def`; anything else is async."""
    assert _actor_kind(SyncPingActor) == ActorKind.SYNC
    assert _actor_kind(AsyncActorWithSyncSupervise) == ActorKind.ASYNC
    assert _actor_kind(NoEndpointActorWithSyncSupervise) == ActorKind.ASYNC


@pytest.mark.parametrize(
    "actor_class,match",
    [
        (MixedEndpointActor, "mixes both async and sync"),
        (SyncActorWithAsyncCleanup, "async __cleanup__"),
        (AsyncActorWithSyncCleanup, "synchronous __cleanup__"),
        (SyncActorWithAsyncSupervise, "async __supervise__"),
        (SyncActorWithAsyncUndeliverable, "async _handle_undeliverable_message"),
        (SyncActorWithAsyncDeliveryFailure, "async _handle_delivery_failure_event"),
        (SyncActorWithAsyncInvalidReference, "async _handle_invalid_reference"),
        (SyncActorWithAsyncExpiredDelivery, "async _handle_expired_delivery"),
        (ActorWithInnerEndpoint, "collides with an endpoint name: attribute=_inner,"),
    ],
)
@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_invalid_actor_is_rejected_before_native_spawn(
    actor_class: type[Actor], match: str
) -> None:
    """SA-5: a class whose endpoints or hooks don't match its kind, or with an
    endpoint whose name a mesh already uses, is rejected before the native
    spawn is attempted."""
    proc = spawn_procs_on_this_host({"gpus": 1})
    with patch.object(proc_mesh_mod, "HyProcMesh") as native:
        with pytest.raises(ValueError, match=match):
            proc.spawn("mismatched", actor_class)
    native.spawn_async.assert_not_called()

    await proc.stop()


@pytest.mark.timeout(60)
def test_invalid_launcher_is_rejected_before_install() -> None:
    """SA-5: a launcher with an endpoint whose name a mesh already uses is
    rejected before it is installed, although installing builds no mesh."""
    host = this_host()
    native = MagicMock()
    native.set_proc_launcher = AsyncMock(
        side_effect=AssertionError("installed before the launcher was checked")
    )

    async def resolved() -> MagicMock:
        return native

    with patch.object(
        HostMesh, "_hy_host_mesh", new_callable=PropertyMock, side_effect=resolved
    ):
        with pytest.raises(
            ValueError, match="collides with an endpoint name: attribute=_inner,"
        ):
            host.set_proc_launcher(LauncherWithInnerEndpoint).get()
    native.set_proc_launcher.assert_not_called()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_async_actor_may_keep_a_sync_supervise() -> None:
    """Only a sync actor must have a sync `__supervise__` (SA-5). An async
    actor, or one with no endpoints, may keep a sync one."""
    proc = spawn_procs_on_this_host({"gpus": 1})
    with_endpoint = proc.spawn("async_sync_supervise", AsyncActorWithSyncSupervise)
    assert await with_endpoint.ping.call_one() == 1
    no_endpoints = proc.spawn("no_endpoints", NoEndpointActorWithSyncSupervise)
    await cast(ActorMesh, no_endpoints).initialized

    await proc.stop()


@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "distributed_proc_mesh"],
)
@pytest.mark.parametrize(
    "actor_class",
    [ExceptionActor, ExceptionActorSync],
)
@pytest.mark.parametrize("num_procs", [1, 2])
async def test_actor_exception(mesh, actor_class, num_procs) -> None:
    """
    Test that exceptions raised in actor endpoints are propagated to the client.
    """
    proc = mesh({"gpus": num_procs})
    exception_actor = proc.spawn("exception_actor", actor_class)

    with pytest.raises(ActorError, match="This is a test exception") as raised:
        if num_procs == 1:
            await exception_actor.raise_exception.call_one()
        else:
            await exception_actor.raise_exception.call()

    error = raised.value
    assert error.exception is error.__cause__
    assert str(error.exception) == "This is a test exception"
    assert re.fullmatch(
        r"Actor call exception_actor\S*\.raise_exception failed\.", error.message
    )
    assert error.exception_formatted.startswith(
        "Traceback of where the remote call failed (most recent call last):\n"
    )
    assert error.exception_formatted.endswith("Exception: This is a test exception\n")
    assert str(error) == f"{error.message}\n {error.exception_formatted}"
    await proc.stop()


@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "distributed_proc_mesh"],
)
@pytest.mark.parametrize(
    "actor_class",
    [ExceptionActor, ExceptionActorSync],
)
@pytest.mark.parametrize("num_procs", [1, 2])
def test_actor_exception_sync(mesh, actor_class, num_procs) -> None:
    """
    Test that exceptions raised in actor endpoints are propagated to the client.
    """
    proc = mesh({"gpus": num_procs})
    exception_actor = proc.spawn("exception_actor", actor_class)

    with pytest.raises(ActorError, match="This is a test exception"):
        if num_procs == 1:
            exception_actor.raise_exception.call_one().get()
        else:
            exception_actor.raise_exception.call().get()

    proc.stop().get()


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "distributed_proc_mesh"],
)
@pytest.mark.parametrize(
    "actor_class",
    [ExceptionActor, ExceptionActorSync],
)
@pytest.mark.parametrize("num_procs", [1, 2])
@isolate_in_subprocess
async def test_actor_init_exception(mesh, actor_class, num_procs) -> None:
    """
    Test that exceptions raised in actor initializers are propagated as supervision faults.
    __init__ exceptions become supervision errors delivered to the unhandled_fault_hook.
    """
    faults = []
    faulted = asyncio.Event()

    def fault_hook(failure):
        faults.append(failure)
        if len(faults) >= num_procs:
            faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = mesh({"gpus": num_procs})
    proc.spawn("exception_actor", actor_class, except_on_init=True)

    # Wait for the faults to arrive at the hook
    await asyncio.wait_for(faulted.wait(), timeout=15.0)

    # Verify the fault was received
    assert len(faults) >= num_procs, f"Expected {num_procs} faults, got {len(faults)}"
    for fault in faults:
        fault_str = str(fault)
        assert "exception_actor" in fault_str
        assert "This is an exception from __init__" in fault_str

    await proc.stop()


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "distributed_proc_mesh"],
)
@pytest.mark.parametrize(
    "actor_class",
    [ExceptionActor, ExceptionActorSync],
)
@pytest.mark.parametrize("num_procs", [1, 2])
@isolate_in_subprocess
def test_actor_init_exception_sync(mesh, actor_class, num_procs) -> None:
    """
    Test that exceptions raised in actor initializers are propagated as supervision faults.
    __init__ exceptions become supervision errors delivered to the unhandled_fault_hook.
    """
    import threading

    faults = []
    faulted = threading.Event()

    def fault_hook(failure):
        faults.append(failure)
        if len(faults) >= num_procs:
            faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = mesh({"gpus": num_procs})
    proc.spawn("exception_actor", actor_class, except_on_init=True)

    # Wait for the faults to arrive at the hook
    assert faulted.wait(timeout=15.0), "Timed out waiting for faults"

    # Verify the fault was received
    assert len(faults) >= num_procs, f"Expected {num_procs} faults, got {len(faults)}"
    for fault in faults:
        fault_str = str(fault)
        assert "exception_actor" in fault_str
        assert "This is an exception from __init__" in fault_str

    proc.stop().get()


@pytest.mark.timeout(60)
@pytest.mark.parametrize("actor_class", [ExceptionActor, ExceptionActorSync])
@isolate_in_subprocess
async def test_broadcast_exception_with_no_reply_port_kills_actor(actor_class) -> None:
    """A plain `Exception` from an endpoint invoked with *no reply port*
    (fire-and-forget `broadcast()`) fails the actor: the return is dropped, the
    exception escapes through `DroppingPort.exception`, and the actor is killed,
    surfacing as a supervision fault at the client. Parametrized over both
    dispatch modes because the kill reaches `Signal::Kill` by different paths
    (direct: the endpoint task resolves `Err`; queue: `_dispatch_loop` calls
    `self_instance.kill`). The existing broadcast-failure coverage uses a
    `BaseException`; this pins the plain-`Exception` path."""
    faults = []
    faulted = asyncio.Event()

    def fault_hook(failure):
        faults.append(failure)
        faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("exception_actor", actor_class)

    actor.raise_exception.broadcast()  # no reply port => the actor dies
    await asyncio.wait_for(faulted.wait(), timeout=15.0)

    assert len(faults) >= 1
    fault_str = str(faults[0])
    assert "exception_actor" in fault_str
    assert "This is a test exception" in fault_str

    await proc.stop()


@pytest.mark.timeout(60)
@pytest.mark.parametrize("actor_class", [ExceptionActor, ExceptionActorSync])
@isolate_in_subprocess
async def test_reply_port_exception_returns_to_caller_and_actor_survives(
    actor_class,
) -> None:
    """The reply-port half of the contract, and the only cell where the actor
    lives: an endpoint `Exception` called *with* a reply port comes back to the
    caller as `ActorError`, the actor stays alive (a follow-up call succeeds),
    and no supervision fires (a surviving actor is not a failure). The suite
    already asserts the `ActorError`; the survival and the supervision-silence
    are what this adds."""
    faults = []
    monarch.actor.unhandled_fault_hook = lambda failure: faults.append(failure)
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("exception_actor", actor_class)

    with pytest.raises(ActorError, match="This is a test exception"):
        await actor.raise_exception.call_one()

    # the actor survived: a subsequent call still works
    await actor.noop.call_one()

    # supervision faults reach the hook asynchronously; drain so a late delivery
    # can't slip past the empty-check below.
    await asyncio.sleep(0.5)

    # and no supervision fired for the handled exception
    assert faults == [], f"expected no supervision faults, got {faults}"

    await proc.stop()


class ExplicitPortFailingActor(Actor):
    @endpoint(explicit_response_port=True)
    async def fail(self, port: Port[None]) -> None:
        raise Exception("This is a test exception")


class ExplicitPortFailingActorSync(Actor):
    @endpoint(explicit_response_port=True)
    def fail(self, port: Port[None]) -> None:
        raise Exception("This is a test exception")


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "actor_class", [ExplicitPortFailingActor, ExplicitPortFailingActorSync]
)
@isolate_in_subprocess
async def test_explicit_response_port_exception_kills_actor(actor_class) -> None:
    """A plain `@endpoint(explicit_response_port=True)` that raises instead of
    sending via its port kills the actor: the explicit-port declaration rebinds
    the ambient response port to `DroppingPort`, so the raise takes the no-port
    kill path and the caller sees a `SupervisionError`. The
    `@concurrent_endpoint(explicit_response_port=True)` form behaves the same
    way: an escaped exception likewise kills the actor (see
    `test_concurrent_explicit_port_exception_kills_actor` in
    `test_concurrent_endpoints.py`)."""
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("explicit_port_actor", actor_class)

    with pytest.raises(SupervisionError) as raised:
        await asyncio.wait_for(actor.fail.call_one(), timeout=15)

    error = raised.value.__cause__
    assert isinstance(error, ActorError)
    assert error.message == "Actor call explicit_port_actor.fail failed."
    assert str(error.__cause__) == "This is a test exception"
    await proc.stop()


def _raise_labeled(message: str) -> None:
    try:
        raise LabeledError(message, "user")
    except LabeledError as e:
        raise RuntimeError("wrapped") from e


class FailingActor(Actor):
    def __init__(self, fail_on_init: bool = False) -> None:
        if fail_on_init:
            _raise_labeled("user failure")

    @endpoint
    async def noop(self) -> None:
        pass

    @endpoint
    async def fail(self) -> None:
        _raise_labeled("user failure")

    @concurrent_endpoint
    async def fail_concurrently(self) -> None:
        _raise_labeled("user failure")


class FailingActorSync(Actor):
    def __init__(self, fail_on_init: bool = False) -> None:
        if fail_on_init:
            _raise_labeled("user failure")

    @endpoint
    def noop(self) -> None:
        pass

    @endpoint
    def fail(self) -> None:
        _raise_labeled("user failure")


def _assert_labeled_actor_error(error: object, call: str) -> None:
    assert isinstance(error, ActorError)
    assert error.message == f"Actor call {call} failed."
    wrapped = error.__cause__
    assert isinstance(wrapped, RuntimeError)
    cause = wrapped.__cause__
    assert isinstance(cause, LabeledError)
    assert str(cause) == "user failure"
    assert cause.label == "user"


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "actor_class,path",
    [
        (FailingActor, "__init__"),
        (FailingActorSync, "__init__"),
        (FailingActor, "fail"),
        (FailingActorSync, "fail"),
        (FailingActor, "fail_concurrently"),
    ],
)
@isolate_in_subprocess
def test_exception_that_kills_actor_is_delivered(actor_class, path) -> None:
    """An exception that kills an actor, from its constructor, from an endpoint
    with no reply port, or from a concurrent endpoint with no reply port,
    reaches its supervisor as `MeshFailure.actor_error`, and a later caller's
    `SupervisionError` has it as `__cause__`, with its chain and attributes."""
    failures: list[MeshFailure] = []
    faulted = threading.Event()

    def fault_hook(failure: MeshFailure) -> None:
        failures.append(failure)
        faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("failing", actor_class, fail_on_init=path == "__init__")
    if path != "__init__":
        getattr(actor, path).broadcast()
    assert faulted.wait(timeout=30), "timed out waiting for the fault"

    call = f"failing.{path}"
    failure = failures[0]
    _assert_labeled_actor_error(failure.actor_error, call)
    report = failure.report()
    assert f"Actor call {call} failed." in report
    assert "RuntimeError: wrapped" in report
    assert "LabeledError: user failure" in report
    assert "explicitly aborted" not in report
    error = failure.error
    assert type(error) is ActorFailedError
    assert str(error) == report
    _assert_labeled_actor_error(error.__cause__, call)

    with pytest.raises(ActorFailedError) as raised:
        actor.noop.call_one().get(timeout=30)
    assert raised.value.endpoint is not None
    _assert_labeled_actor_error(raised.value.__cause__, call)

    proc.stop().get()


class ExitingActor(Actor):
    @endpoint
    def pid(self) -> int:
        return os.getpid()

    @endpoint
    def exit(self, code: int) -> None:
        os._exit(code)


@pytest.mark.timeout(120)
@pytest.mark.parametrize("how", ["exit", "kill"])
@isolate_in_subprocess
def test_process_exit_is_typed(how: str) -> None:
    """An actor whose process exits fails with `ProcessExitedError`, which
    carries the exit code or the signal."""
    failures: list[MeshFailure] = []
    faulted = threading.Event()

    def fault_hook(failure: MeshFailure) -> None:
        failures.append(failure)
        faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("exiting", ExitingActor)
    pid = actor.pid.call_one().get(timeout=30)
    if how == "exit":
        actor.exit.broadcast(3)
    else:
        os.kill(pid, signal.SIGKILL)
    assert faulted.wait(timeout=60), "timed out waiting for the fault"

    error = failures[0].error
    assert type(error) is ProcessExitedError, (type(error), str(error))
    if how == "exit":
        assert (error.exit_code, error.signal) == (3, None)
    else:
        assert (error.exit_code, error.signal) == (None, signal.SIGKILL)
    assert not error.core_dumped
    assert error.__cause__ is None
    assert failures[0].actor_error is None

    proc.stop().get()


class UnreconstructableFailureActor(Actor):
    @endpoint
    async def fail(self) -> None:
        raise BrokenConstructorError("original failure", label="user")


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_unreconstructable_exception_that_kills_actor_is_delivered() -> None:
    """An exception that cannot be rebuilt on the supervisor arrives as a
    `RemoteException` with its type name, message, and attributes."""
    failures: list[MeshFailure] = []
    faulted = threading.Event()

    def fault_hook(failure: MeshFailure) -> None:
        failures.append(failure)
        faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("broken", UnreconstructableFailureActor)
    actor.fail.broadcast()
    assert faulted.wait(timeout=30), "timed out waiting for the fault"

    error = failures[0].actor_error
    assert isinstance(error, ActorError)
    fallback = error.__cause__
    assert isinstance(fallback, RemoteException)
    assert fallback.type_name.endswith(".BrokenConstructorError")
    assert fallback.message == "original failure"
    assert fallback.__dict__["label"] == "user"

    proc.stop().get()


class PanicActor(Actor):
    @endpoint
    async def cause_panic(self) -> None:
        """Raise a Rust panic, which pyo3 re-raises into Python as a
        `PanicException` (a `BaseException`, not an `Exception`)."""
        panicking_function()


class PanicActorSync(Actor):
    @endpoint
    def cause_panic(self) -> None:
        panicking_function()


@pytest.mark.timeout(60)
@pytest.mark.parametrize("actor_class", [PanicActor, PanicActorSync])
@isolate_in_subprocess
async def test_endpoint_panic_kills_actor(
    actor_class: type[PanicActor] | type[PanicActorSync],
) -> None:
    """A Rust panic in an endpoint surfaces in Python as a pyo3 `PanicException`
    (a `BaseException`, not an `Exception`), which kills the actor and arrives as
    a supervision fault. This is a different path from a plain `Exception`:
    the `except BaseException` in `_Actor.handle` (or `handle_sync` for a sync
    actor) routes it through `_QueuePanicFlag` and the dispatch loop, never the
    response port. The fault reason's exact text is racy (a known
    signal_panic-vs-Aborted format race), so this pins death and delivery, not
    the message string."""
    faults = []
    faulted = asyncio.Event()

    def fault_hook(failure):
        faults.append(failure)
        faulted.set()

    monarch.actor.unhandled_fault_hook = fault_hook
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("panic_actor", actor_class)

    actor.cause_panic.broadcast()  # no reply port => the actor dies
    await asyncio.wait_for(faulted.wait(), timeout=15.0)

    assert len(faults) >= 1
    assert "panic_actor" in str(faults[0])

    await proc.stop()


class SuperviseExceptionParent(Actor):
    """Owner actor that records `__supervise__` faults from a child it spawns.

    Pins that a plain-`Exception` no-reply-port kill in the child is delivered
    to the owner's supervisor callback, not only the root fault hook. Existing
    `__supervise__` coverage drives the child with supervision-specific failures
    rather than a plain `Exception`.
    """

    def __init__(self, proc_mesh: ProcMesh) -> None:
        self.child = proc_mesh.spawn("exception_actor", ExceptionActor)
        self.failures: list[MeshFailure] = []
        self.faulted = asyncio.Event()

    @endpoint
    async def child_broadcast_fail(self) -> None:
        await self.child.noop.call()  # ensure the child is alive first
        # no reply port => the child dies; the failure must still reach
        # __supervise__ on the owner.
        self.child.raise_exception.broadcast()
        await asyncio.wait_for(self.faulted.wait(), timeout=30)

    @endpoint
    async def get_failures(self) -> list[str]:
        # MeshFailure is not picklable, so return strings.
        return [str(f) for f in self.failures]

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.failures.append(failure)
        self.faulted.set()
        return True  # suppress so the fault does not propagate further


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_no_reply_port_exception_delivered_to_supervisor() -> None:
    """End-to-end supervision: a plain `Exception` from a child endpoint invoked
    with no reply port (`broadcast()`) is delivered to the owner's
    `__supervise__` as a `MeshFailure`. Companion to
    `test_broadcast_exception_with_no_reply_port_kills_actor`, which pins the
    kill at the root fault hook; this pins the parent-delivery half."""
    pm = spawn_procs_on_this_host({"gpus": 1})
    # A separate mesh for the child avoids an intermittent same-mesh spawn race
    # (see the other supervise tests).
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", SuperviseExceptionParent, second_mesh)

    await supervisor.child_broadcast_fail.call()
    result = await supervisor.get_failures.call()
    result = [f for _, f in result]
    assert len(result) == 1
    r = result[0]
    assert len(r) >= 1, f"expected at least one supervision event, got {len(r)}"
    for msg in r:
        assert "MeshFailure" in msg
        assert "exception_actor" in msg

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "distributed_proc_mesh"],
)
async def test_actor_error_message(mesh) -> None:
    """
    Test that exceptions raised in actor endpoints capture nested exceptions.
    """
    proc = mesh({"gpus": 2})
    exception_actor = proc.spawn("exception_actor", NestedExceptionActor)

    with pytest.raises(ActorError) as exc_info:
        await exception_actor.raise_exception_with_cause.call()

    assert "Inner exception" in str(exc_info.value)
    assert "Outer exception" in str(exc_info.value)
    # Make sure both exception messages are present in the message.
    report = "".join(traceback.format_exception(exc_info.value))
    assert "Inner exception" in report
    assert "Outer exception" in report
    # Make sure the "cause" is set.
    assert (
        "The above exception was the direct cause of the following exception" in report
    )
    exception = exc_info.value.__cause__
    assert isinstance(exception, Exception)
    assert str(exception.__cause__) == "Inner exception"
    assert exception.__context__ is exception.__cause__
    assert exception.__suppress_context__

    with pytest.raises(ActorError) as exc_info:
        await exception_actor.raise_exception_with_context.call()

    # Make sure both exception messages are present in the message.
    report = "".join(traceback.format_exception(exc_info.value))
    assert "Inner exception" in report
    assert "Outer exception" in report
    # Make sure the "cause" is set.
    assert (
        "During handling of the above exception, another exception occurred" in report
    )
    exception = exc_info.value.__cause__
    assert isinstance(exception, Exception)
    assert exception.__cause__ is None
    assert str(exception.__context__) == "Inner exception"
    assert not exception.__suppress_context__

    await proc.stop()


class BrokenConstructorError(Exception):
    def __init__(self, message: str, *, label: str) -> None:
        super().__init__(message)
        self.label = label
        self.unpicklable: object | None = None


class LabeledError(ValueError):
    def __init__(self, message: str, label: str = "unknown") -> None:
        super().__init__(message)
        self.label = label


class UnprintableAttribute:
    def __repr__(self) -> str:
        raise RuntimeError("broken repr")


class UnprintableError(BrokenConstructorError):
    def __str__(self) -> str:
        raise RuntimeError("broken str")


class BrokenExceptionActor(Actor):
    @endpoint
    async def fail(self, failure: str, broken_at: str) -> None:
        broken = BrokenConstructorError("original failure", label="user")
        if failure == "pickle":
            broken.unpicklable = threading.Lock()
        inner = broken if broken_at == "cause" else ValueError("inner failure")
        outer = broken if broken_at == "outer" else RuntimeError("outer failure")
        raise outer from inner


@pytest.mark.parametrize("broken_at", ["cause", "outer"])
@pytest.mark.parametrize("failure", ["pickle", "unpickle"])
async def test_actor_error_remote_unserializable_exception(
    broken_at: str, failure: str
) -> None:
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("broken_exception_actor", BrokenExceptionActor)

    with pytest.raises(ActorError) as exc_info:
        await actor.fail.call_one(failure, broken_at)

    exception = exc_info.value.__cause__
    assert isinstance(exception, Exception)
    fallback = exception if broken_at == "outer" else exception.__cause__
    assert isinstance(fallback, RemoteException)
    assert fallback.type_name.endswith(".BrokenConstructorError")
    assert fallback.message == "original failure"
    assert "original failure" in "".join(traceback.format_exception(exc_info.value))
    await proc.stop()


@pytest.mark.parametrize("broken_at", ["cause", "outer"])
@pytest.mark.parametrize("failure", ["pickle", "unpickle"])
@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_unserializable_exception(
    broken_at: str, failure: str, dump_fn
) -> None:
    broken = BrokenConstructorError("original failure", label="user")
    if failure == "pickle":
        broken.unpicklable = threading.Lock()
    inner = broken if broken_at == "cause" else ValueError("inner failure")
    outer = broken if broken_at == "outer" else RuntimeError("outer failure")
    outer.__cause__ = inner
    error = ActorError.from_exception(outer)

    buffer = io.BytesIO()
    dump_fn(error, buffer)
    restored = pickle.loads(buffer.getvalue())

    assert isinstance(restored, ActorError)
    assert str(restored) == str(error)
    exception = restored.__cause__
    assert isinstance(exception, Exception)
    fallback = exception if broken_at == "outer" else exception.__cause__
    assert isinstance(fallback, RemoteException)
    assert fallback.type_name.endswith(".BrokenConstructorError")
    assert fallback.message == "original failure"
    if broken_at == "outer":
        assert isinstance(exception.__cause__, ValueError)
    else:
        assert isinstance(exception, RuntimeError)


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_pickle_preserves_exception_graph(dump_fn) -> None:
    inner = LabeledError("inner", "user")
    outer = RuntimeError("outer")
    outer.__cause__ = inner
    outer.__context__ = inner
    inner.__context__ = outer
    error = ActorError(exception=outer, message="endpoint failed")

    buffer = io.BytesIO()
    dump_fn(error, buffer)
    restored = pickle.loads(buffer.getvalue())

    assert str(restored) == str(error)
    assert restored.message == error.message
    assert restored.exception_formatted == error.exception_formatted
    assert restored.args == ("endpoint failed",)
    assert isinstance(restored.__cause__, RuntimeError)
    assert restored.exception is restored.__cause__
    assert restored.__context__ is restored.__cause__
    assert restored.__suppress_context__
    cause = restored.__cause__.__cause__
    assert isinstance(cause, LabeledError)
    assert cause.label == "user"
    assert cause is restored.__cause__.__context__
    assert cause.__context__ is restored.__cause__
    assert restored.__cause__.__suppress_context__
    assert outer.__cause__ is inner
    assert outer.__context__ is inner
    assert inner.__context__ is outer


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_survives_broken_formatters(dump_fn) -> None:
    cause = UnprintableError("remote failure", label="user")
    cause.unpicklable = UnprintableAttribute()
    error = ActorError(cause, "endpoint failed")
    buffer = io.BytesIO()

    dump_fn(error, buffer)
    restored = pickle.loads(buffer.getvalue())

    assert isinstance(restored, ActorError)
    assert restored.exception is restored.__cause__
    assert isinstance(restored.exception, RemoteException)
    assert restored.exception.message == "<exception str() failed>"
    assert isinstance(restored.exception.__dict__["unpicklable"], UnprintableAttribute)
    assert str(restored) == str(error)


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_pickle_preserves_shared_plain_exceptions(dump_fn) -> None:
    inner = LabeledError("inner", "user")
    outer = RuntimeError("outer")
    outer.__cause__ = inner
    outer.__context__ = inner
    inner.__context__ = outer
    buffer = io.BytesIO()

    dump_fn((outer, inner, outer), buffer)
    first, cause, repeated = pickle.loads(buffer.getvalue())

    assert isinstance(first, RuntimeError)
    assert first is repeated
    assert isinstance(cause, LabeledError)
    assert cause.label == "user"
    assert first.__cause__ is cause
    assert first.__context__ is cause
    assert cause.__context__ is first


def test_actor_error_message_only_constructor() -> None:
    error = ActorError("endpoint failed")
    assert str(error) == "endpoint failed"
    assert error.args == ("endpoint failed",)
    assert error.__cause__ is None


def test_actor_error_legacy_report_includes_forwarded_failure_once() -> None:
    actor = ActorAddr(addr="local:0", proc_name="worker", actor_name="child")
    child = ActorError.from_call(ValueError("remote failure"), "child.fail", actor)
    parent = ActorError.from_call(child, "parent.fail", actor)

    assert parent.__cause__ is child
    assert "ActorError: Actor call child.fail failed." in parent.exception_formatted
    assert parent.exception_formatted.count("ValueError: remote failure") == 1


def test_actor_error_from_call_notes_raised_chain() -> None:
    trainer = ActorAddr(
        addr="tcp:[::1]:1234", proc_name="worker-a", actor_name="trainer"
    )
    coordinator = ActorAddr(
        addr="tcp:[::1]:5678", proc_name="worker-b", actor_name="coordinator"
    )
    unraised = KeyError("never raised")
    try:
        try:
            raise ValueError("remote failure")
        except ValueError as cause:
            cause.__cause__ = unraised
            raise RuntimeError("step failed") from cause
    except RuntimeError as error:
        failure = error
        child = ActorError.from_call(error, "trainer.step", trainer)
    try:
        raise child
    except ActorError as received:
        parent = ActorError.from_call(received, "coordinator.step", coordinator)

    trainer_note = f"[Remote traceback frames above from {trainer}]"
    coordinator_note = f"[Remote traceback frames above from {coordinator}]"
    assert failure.__notes__ == [trainer_note]
    assert failure.__cause__ is not None
    assert failure.__cause__.__notes__ == [trainer_note]
    assert not hasattr(unraised, "__notes__")
    # `child` was raised in the coordinator; its chain keeps the trainer's notes.
    assert parent.__cause__ is child
    assert child.__notes__ == [coordinator_note]
    assert not hasattr(parent, "__notes__")


@pytest.mark.parametrize("wrapped", [False, True])
def test_actor_error_dropping_port_preserves_user_exception(wrapped: bool) -> None:
    inner = ValueError("inner")
    outer = RuntimeError("outer")
    outer.__cause__ = inner
    error = ActorError.from_exception(outer) if wrapped else outer

    with pytest.raises(RuntimeError) as raised:
        DroppingPort().exception(error)

    assert raised.value is outer
    assert raised.value.__cause__ is inner


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
@pytest.mark.parametrize(
    "error",
    [
        SupervisionError("failed", "actor.call"),
        ActorFailedError("failed"),
        SupervisionHandlerError("failed"),
        ProcessExitedError("failed", "actor.call", None, 9, True),
        ProcessExitedError("failed", None, 3, None, False),
        ActorUnreachableError("failed"),
        ActorGoneError("failed"),
        ActorStoppedError("failed"),
    ],
)
def test_supervision_error_survives_transport(dump_fn, error) -> None:
    """Every supervision error class keeps its class and fields in transit,
    including inside an `ActorError`."""
    buffer = io.BytesIO()
    dump_fn(ActorError.from_exception(error), buffer)

    restored = pickle.loads(buffer.getvalue()).__cause__

    assert type(restored) is type(error)
    assert restored.args == error.args
    assert restored.endpoint == error.endpoint
    assert str(restored) == str(error)
    if isinstance(error, ProcessExitedError):
        assert (restored.exit_code, restored.signal, restored.core_dumped) == (
            error.exit_code,
            error.signal,
            error.core_dumped,
        )


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_exception_group_members_keep_their_causes(dump_fn) -> None:
    """An `ActorError` inside a transported exception group keeps its cause."""
    member = ActorError.from_exception(
        ActorUnreachableError("lost"), "Actor call a.b failed"
    )
    buffer = io.BytesIO()
    dump_fn(ExceptionGroup("calls failed", [member]), buffer)

    restored = pickle.loads(buffer.getvalue())

    assert isinstance(restored, ExceptionGroup)
    (restored_member,) = restored.exceptions
    assert isinstance(restored_member, ActorError)
    assert type(restored_member.__cause__) is ActorUnreachableError
    assert str(restored_member.__cause__) == "lost"


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_unpicklable_attribute_keeps_supervision_error_class(dump_fn) -> None:
    """An exception with an attribute that does not pickle is rebuilt from its
    class and arguments, not replaced by a `RemoteException`."""
    error = ProcessExitedError("killed", None, None, 9, False)
    error.__dict__.update(lock=threading.Lock(), label="infra")
    buffer = io.BytesIO()
    dump_fn(error, buffer)

    restored = pickle.loads(buffer.getvalue())

    assert type(restored) is ProcessExitedError
    assert restored.signal == 9
    assert restored.__dict__["label"] == "infra"
    assert "lock" in restored.__dict__


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_raise_from_survives_transport(dump_fn) -> None:
    inner = LabeledError("inner failure", "user")
    buffer = io.BytesIO()
    try:
        raise ActorError("endpoint failed") from inner
    except ActorError as error:
        dump_fn(error, buffer)

    restored = pickle.loads(buffer.getvalue())

    assert isinstance(restored, ActorError)
    assert str(restored) == "endpoint failed"
    assert isinstance(restored.__cause__, LabeledError)
    assert restored.__cause__.label == "user"
    assert restored.__context__ is None
    assert restored.__suppress_context__
    assert inner.__cause__ is None
    assert inner.__context__ is None


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_reconstructs_traceback_and_preserves_notes(dump_fn) -> None:
    original = LabeledError("remote failure", "user")
    original.add_note("original diagnostic")
    buffer = io.BytesIO()
    try:
        raise original
    except LabeledError as error:
        expected = traceback.extract_tb(error.__traceback__)
        dump_fn(error, buffer)

    restored = pickle.loads(buffer.getvalue())

    assert type(restored) is LabeledError
    assert restored.args == original.args
    assert restored.label == original.label
    assert restored.__notes__ == ["original diagnostic"]
    assert original.__dict__.get("remote_traceback") is None
    assert restored.__dict__["remote_traceback"]
    actual = traceback.extract_tb(restored.__traceback__)
    assert [(f.filename, f.name, f.lineno, f.line) for f in actual] == [
        (f.filename, f.name, f.lineno, f.line) for f in expected
    ]
    tb = restored.__traceback__
    while tb is not None:
        assert tb.tb_frame.f_locals == {}
        assert tb.tb_frame.f_globals == {}
        assert tb.tb_frame.f_builtins == {}
        assert tb.tb_frame.f_back is None
        tb = tb.tb_next


@pytest.mark.parametrize("dump_fn", [dump, torch_dump])
def test_actor_error_forwarding_preserves_received_traceback(dump_fn) -> None:
    original = LabeledError("remote failure", "user")
    original.add_note("original diagnostic")
    trainer = ActorAddr(
        addr="tcp:[::1]:1234", proc_name="worker-a", actor_name="trainer"
    )
    coordinator = ActorAddr(
        addr="tcp:[::1]:5678", proc_name="worker-b", actor_name="coordinator"
    )
    first_buffer = io.BytesIO()
    try:
        raise original
    except LabeledError as error:
        dump_fn(ActorError.from_call(error, "trainer.step", trainer), first_buffer)
    received = pickle.loads(first_buffer.getvalue()).exception
    first_stack = traceback.extract_tb(received.__traceback__)
    second_buffer = io.BytesIO()
    try:
        raise received
    except LabeledError as error:
        expected = traceback.extract_tb(error.__traceback__)
        dump_fn(
            ActorError.from_call(error, "coordinator.step", coordinator),
            second_buffer,
        )

    restored = pickle.loads(second_buffer.getvalue()).exception

    assert type(restored) is LabeledError
    assert restored.__notes__ == [
        "original diagnostic",
        f"[Remote traceback frames above from {trainer}]",
        f"[Remote traceback frames above from {coordinator}]",
    ]
    assert restored.__dict__["remote_traceback"]
    actual = traceback.extract_tb(restored.__traceback__)
    assert [(f.filename, f.name, f.lineno) for f in actual] == [
        (f.filename, f.name, f.lineno) for f in expected
    ]
    assert len(actual) == len(first_stack) + 1


# oss_skip: drives the Buck-provided `test_bin` resource, which the OSS layout
# does not have.
@pytest.mark.oss_skip
@pytest.mark.timeout(60)
@pytest.mark.parametrize("wrap_local_error", [False, True])
def test_actor_error_main_thread_printout(wrap_local_error: bool) -> None:
    binary = importlib.resources.files("monarch.python.tests").joinpath("test_bin")
    args = [str(binary), "error-actor-chain"]
    if wrap_local_error:
        args.append("--wrap-local-error")

    result = subprocess.run(args, capture_output=True, text=True, timeout=30)

    assert result.returncode == 1, result.stderr
    native_traceback, wrapper, legacy_report = result.stderr.partition(
        "ActorError: Actor call printout_actor.raise_with_cause failed.\n"
    )
    assert wrapper
    lines = native_traceback.splitlines()
    assert lines.count("ValueError: training data not found") == 1
    assert lines.count("RuntimeError: failed to initialize trainer") == 1
    assert native_traceback.count("[Remote traceback frames above from ") == 2
    assert "Traceback of where the remote call failed" in legacy_report
    assert "raise_with_cause" in native_traceback
    assert "call_one().get()" in native_traceback
    if wrap_local_error:
        assert "RuntimeError: local training request failed" in result.stderr


'''
# oss_skip: importlib not pulling resource correctly in git CI, needs to be revisited
@pytest.mark.oss_skip
@pytest.mark.parametrize("num_procs", [1, 2])
@pytest.mark.parametrize("sync_endpoint", [False, True])
@pytest.mark.parametrize("sync_test_impl", [False, True])
@pytest.mark.parametrize("endpoint_name", ["cause_segfault", "cause_panic"])
@pytest.mark.parametrize("api_ver", [ApiVersion.V0, ApiVersion.V1])
def test_actor_supervision(num_procs, sync_endpoint, sync_test_impl, endpoint_name, api_ver):
    """
    Test that an endpoint causing spontaenous process exit is handled by the supervisor.

    Today, these events are delivered to the client and cause the client process
    to exit with a non-zero code, so the only way we can test it is via a
    subprocess harness.
    """
    # Run the segfault test in a subprocess
    test_bin = importlib.resources.files("monarch.python.tests").joinpath("test_bin")
    cmd = [
        str(test_bin),
        "error-endpoint",
        f"--num-procs={num_procs}",
        f"--sync-endpoint={sync_endpoint}",
        f"--sync-test-impl={sync_test_impl}",
        f"--endpoint-name={endpoint_name}",
        f"--v1={api_ver == ApiVersion.V1}",
    ]
    try:
        print("running cmd", " ".join(cmd))
        process = subprocess.run(cmd, capture_output=True, timeout=180)
    except subprocess.TimeoutExpired as e:
        print("timeout expired")
        if e.stdout is not None:
            print(e.stdout.decode())
        if e.stderr is not None:
            print(e.stderr.decode())
        raise

    # Assert that the subprocess exited with a non-zero code
    assert "Started function error_test" in process.stdout.decode()
    assert (>
        process.returncode != 0
    ), f"Expected non-zero exit code, got {process.returncode}"
'''


# oss_skip: importlib not pulling resource correctly in git CI, needs to be revisited
@pytest.mark.oss_skip
def test_proc_mesh_bootstrap_error():
    """
    Test that attempts to spawn a ProcMesh with a failure during bootstrap.
    """
    # Run the segfault test in a subprocess
    test_bin = importlib.resources.files("monarch.python.tests").joinpath("test_bin")
    cmd = [str(test_bin), "error-bootstrap"]
    try:
        print("running cmd", " ".join(cmd))
        process = subprocess.run(cmd, capture_output=True, timeout=180)
    except subprocess.TimeoutExpired as e:
        print("timeout expired")
        if e.stdout is not None:
            print(e.stdout.decode())
        if e.stderr is not None:
            print(e.stderr.decode())
        raise

    # Assert that the subprocess exited with a non-zero code
    assert "Started function error_bootstrap" in process.stdout.decode()
    assert process.returncode != 0, (
        f"Expected non-zero exit code, got {process.returncode}"
    )


@pytest.mark.oss_skip
@pytest.mark.parametrize("raise_on_getstate", [True, False])
@pytest.mark.parametrize("raise_on_setstate", [True, False])
@pytest.mark.parametrize("num_procs", [1, 2])
async def test_broken_pickle_class(
    raise_on_getstate, raise_on_setstate, num_procs
) -> None:
    """
    Test that exceptions during pickling/unpickling are properly handled.

    This test creates a BrokenPickleClass instance configured to raise exceptions
    during __getstate__ and/or __setstate__, then passes it to an ExceptionActor's
    print_value endpoint and verifies that an ActorError is raised.
    """
    if not raise_on_getstate and not raise_on_setstate:
        # Pass this test trivially
        return

    proc = spawn_procs_on_this_host({"gpus": num_procs})
    exception_actor = proc.spawn("exception_actor", ExceptionActor)

    # Create a BrokenPickleClass instance configured to raise exceptions
    broken_obj = BrokenPickleClass(
        raise_on_getstate=raise_on_getstate,
        raise_on_setstate=raise_on_setstate,
        exception_message="Test pickle error",
    )

    # On the getstate path, we expect a RuntimeError to be raised locally.
    # On the setstate path, we expect an ActorError to be raised remotely.
    error_type = RuntimeError if raise_on_getstate else ActorError
    error_pattern = "__getstate__ error" if raise_on_getstate else "__setstate__ error"

    with pytest.raises(error_type, match=error_pattern):
        if num_procs == 1:
            await exception_actor.print_value.call_one(broken_obj)
        else:
            await exception_actor.print_value.call(broken_obj)

    await proc.stop()


"""
# oss_skip: importlib not pulling resource correctly in git CI, needs to be revisited
@pytest.mark.oss_skip
async def test_exception_after_wait_unmonitored():
    # Run the test in a subprocess
    test_bin = importlib.resources.files("monarch.python.tests").joinpath("test_bin")
    cmd = [
        str(test_bin),
        "error-unmonitored",
        "--v1=False",
    ]
    try:
        print("running cmd", " ".join(cmd))
        process = subprocess.run(cmd, capture_output=True, timeout=180)
    except subprocess.TimeoutExpired as e:
        print("timeout expired")
        if e.stdout is not None:
            print(e.stdout.decode())
        if e.stderr is not None:
            print(e.stderr.decode())
        raise

    # Assert that the subprocess exited with a non-zero code
    assert "Started function _error_unmonitored" in process.stdout.decode()
    assert (
        process.returncode != 0
    ), f"Expected non-zero exit code, got {process.returncode}"
"""


def _is_zombie(pid: int) -> bool:
    """Return whether a process has exited but has not yet been reaped.

    In an RE sandbox, orphaned processes can remain in this state. Their PIDs
    still exist, so os.kill(pid, 0) alone cannot tell whether they have exited.
    """
    try:
        return psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
    except psutil.ZombieProcess:
        return True
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return False


def is_process_running(pid: int) -> bool:
    """Return whether a process still exists and has not exited.

    An unreaped process has exited even though its PID still exists.
    """
    try:
        os.kill(pid, 0)  # Signal 0 doesn't kill, just checks if process exists
    except OSError:
        return False
    return not _is_zombie(pid)


# oss_skip: importlib not pulling resource correctly in git CI, needs to be revisited
@pytest.mark.oss_skip
def test_python_actor_process_cleanup():
    """
    Test that PythonActor processes are cleaned up when the parent process dies.

    This test spawns an 8 process procmesh and calls an endpoint that returns a normal exception,
    then verifies that all spawned processes have been cleaned up after the spawned binary dies.
    """
    import os
    import signal
    import time

    # Run the error-cleanup test in a subprocess
    test_bin = importlib.resources.files("monarch.python.tests").joinpath("test_bin")
    cmd = [
        str(test_bin),
        "error-cleanup",
    ]

    try:
        print("running cmd", " ".join(cmd))
        process = subprocess.run(cmd, capture_output=True, timeout=180, text=True)
    except subprocess.TimeoutExpired as e:
        print("timeout expired")
        if e.stdout is not None:
            print(e.stdout.decode())
        if e.stderr is not None:
            print(e.stderr.decode())
        raise

    # Read stdout line by line to get child PIDs
    assert "Started function _error_cleanup() for parent process" in process.stdout

    child_pids = set()
    for line in process.stdout.splitlines():
        if line.startswith("CHILD_PIDS: "):
            pids_str = line[len("CHILD_PIDS: ") :]  # noqa
            child_pids = {
                int(pid.strip()) for pid in pids_str.split(",") if pid.strip()
            }
            print(f"Extracted child PIDs: {child_pids}")
            break

    if not child_pids:
        raise AssertionError("No child PIDs found in output")

    assert child_pids, "No child PIDs were collected from subprocess output"

    # Wait for child processes to be cleaned up
    print("Waiting for child processes to be cleaned up...")
    cleanup_timeout = 120
    start_time = time.time()

    still_running = set(child_pids)

    while time.time() - start_time < cleanup_timeout:
        if not still_running:
            print("All child processes have been cleaned up!")
            return

        still_running = {pid for pid in still_running if is_process_running(pid)}

        print(f"Still running child PIDs: {still_running}")
        time.sleep(2)

    # If we get here, some processes are still running
    # Try to clean up remaining processes
    for pid in still_running:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
    raise AssertionError(
        f"Child processes not cleaned up after {cleanup_timeout}s: {still_running}"
    )


class ActorFailureError(BaseException):
    """Exception to simulate actor failure for supervision testing.

    Inherits from BaseException in order that supervision be
    triggered.

    """

    pass


class SyncErrorActor(Actor):
    @endpoint
    def fail_with_supervision_error(self) -> None:
        raise ActorFailureError("Simulated actor failure for supervision testing")

    @endpoint
    def check(self) -> str:
        return "this is a healthy check"

    @endpoint
    def check_with_exception(self) -> None:
        raise RuntimeError("failed the check with app error")

    @endpoint
    def get_pid(self) -> int:
        return os.getpid()

    @endpoint
    def exit_process(self) -> None:
        # Don't use sys.exit, as it raises a SystemExit exception, which would
        # be a separate error path that can be handled.
        os._exit(1)


class ErrorActor(Actor):
    def __init__(self) -> None:
        self._root_gpu_rank = current_rank()["gpus"]

    @endpoint
    async def fail_with_supervision_error(self, rank: int | None = None) -> None:
        if rank is not None and self._root_gpu_rank != rank:
            return
        raise ActorFailureError("Simulated actor failure for supervision testing")

    @endpoint
    async def check(self, i: int | None = None) -> str:
        if i is not None:
            print(f"---start checking: {i}")
            await asyncio.sleep(5)
            print(f"---end checking: {i}")
        return "this is a healthy check"

    @concurrent_endpoint
    async def concurrent_check(self, i: int | None = None) -> str:
        """Variant of check that can run multiple concurrently if there
        is a sleep (non-None i)"""
        if i is not None:
            print(f"---start checking: {i}")
            await asyncio.sleep(5)
            print(f"---end checking: {i}")
        return "this is a healthy check"

    @endpoint
    async def check_with_exception(self) -> None:
        raise RuntimeError("failed the check with app error")

    @endpoint
    async def get_pid(self) -> int:
        return os.getpid()

    @endpoint
    async def exit_process(self) -> None:
        # Same reason as SyncErrorActor.exit_process
        os._exit(1)


class Worker(Actor):
    @endpoint
    def work(self):
        raise ValueError("value error")


class Manager(Actor):
    @endpoint
    async def init(self):
        mesh = spawn_procs_on_this_host({"gpus": 1})
        self.workers = mesh.spawn("Worker", Worker)

    @endpoint
    async def route(self):
        return await self.workers.work.call_one()


@isolate_in_subprocess
async def test_errors_propagated() -> None:
    p_mesh = spawn_procs_on_this_host({"gpus": 1})
    mesh = p_mesh.spawn("manager", Manager)

    await mesh.init.call_one()

    with pytest.raises(ActorError) as err_info:
        await mesh.route.call_one()
    assert "value error" in str(err_info.value)

    # TODO: p_mesh.stop() non-deterministically crashes with exit(1).
    # During shutdown, an undeliverable message bounces back to the
    # HostMeshAgent on the service proc. The service proc has no supervision
    # coordinator, so handle_unhandled_supervision_event calls exit(1).
    # await p_mesh.stop()


@pytest.mark.oss_skip
@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_actor_mesh_supervision_handling() -> None:
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = spawn_procs_on_this_host({"gpus": 1})

    e = proc.spawn("error", ErrorActor)

    # first check() call should succeed
    await e.check.call()

    # throw an application error
    with pytest.raises(ActorError, match="failed the check with app error"):
        await e.check_with_exception.call()

    # actor mesh should still be healthy
    await e.check.call()
    print("before failure")

    # existing call should fail with supervision error
    with pytest.raises(
        SupervisionError,
        match="The actor .* and all its descendants have failed",
    ):
        await e.fail_with_supervision_error.call_one()
    print("after failure")

    # new call should fail with check of health state of actor mesh
    with pytest.raises(
        RuntimeError,
        match="failure on mesh.*error.*with event: "
        "Supervision event: actor.*ErrorActor error.* failed|"
        "The actor.*error.*and all its descendants have failed",
    ):
        await e.check.call()
    print("after subsequent endpoint call")

    # The failed actor does not prevent new spawns on the same proc.
    healthy = proc.spawn("ex", ExceptionActorSync)
    await healthy.initialized
    await healthy.noop.call()

    await proc.stop()


class HealthyActor(Actor):
    @endpoint
    async def check(self):
        return "this is a healthy check"

    @endpoint
    async def check_with_payload(self, payload: str):
        pass


class Intermediate(Actor):
    @endpoint
    async def init_proc_mesh(self):
        mesh = spawn_procs_on_this_host({"gpus": 1})
        self._error_actor = mesh.spawn("error", ErrorActor)
        self._healthy_actor = mesh.spawn("healthy", HealthyActor)

    @endpoint
    async def forward_success(self):
        return await self._error_actor.check.call()

    @endpoint
    async def forward_error(self):
        return await self._error_actor.fail_with_supervision_error.call_one()

    @endpoint
    async def forward_healthy_check(self):
        return await self._healthy_actor.check.call()

    def __supervise__(self, failure) -> bool:
        # Suppress this error from propagating further, the purpose of this actor
        # is to test the v0 supervision handling by creating individual exceptions.
        return True

    def _handle_undeliverable_message(
        self, message: UndeliverableMessageEnvelope
    ) -> bool:
        # Errors delivering messages to error_actor can be ignored, we don't
        # want Intermediate to stop.
        return True


@pytest.mark.skip(reason="flaky")
@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_actor_mesh_supervision_handling_chained_error() -> None:
    proc = spawn_procs_on_this_host({"gpus": 1})

    intermediate_actor = proc.spawn("intermediate", Intermediate)
    await intermediate_actor.init_proc_mesh.call()

    # first forward() call should succeed
    await intermediate_actor.forward_success.call()
    await intermediate_actor.forward_healthy_check.call()

    # in a chain of client -> Intermediate -> ErrorActor, a supervision error
    # happening in ErrorActor will be captured by Intermediate and re-raised
    # as an application error (ActorError).
    with pytest.raises(
        ActorError,
        match="The actor .* and all its descendants have failed",
    ):
        await intermediate_actor.forward_error.call()

    # calling success endpoint should fail with ActorError, but with supervision msg.
    with pytest.raises(
        ActorError,
        match="The actor.*Intermediate intermediate.*ErrorActor error.*and all its descendants have failed",
    ):
        await intermediate_actor.forward_success.call()

    # healthy actor should still be working
    await intermediate_actor.forward_healthy_check.call()

    await proc.stop()


@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "proc_mesh"],
)
@pytest.mark.parametrize(
    "error_actor_cls",
    [ErrorActor, SyncErrorActor],
)
@isolate_in_subprocess
async def test_base_exception_handling(mesh, error_actor_cls) -> None:
    """Test that BaseException subclasses trigger supervision errors.

    This test verifies that both synchronous and asynchronous methods
    that raise ActorFailureError (a BaseException subclass) trigger
    supervision errors properly.

    """
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = mesh({"gpus": 1})
    error_actor = proc.spawn("error", error_actor_cls)

    # The call should raise a SupervisionError
    with pytest.raises(
        SupervisionError,
        match="The actor .* and all its descendants have failed",
    ):
        await error_actor.fail_with_supervision_error.call_one()

    # Subsequent calls should fail with a health state error, including
    # the previous error that had occurred.
    with pytest.raises(
        RuntimeError,
        match="failure on mesh .*error.* at rank 0 with event:.*"
        "Supervision event: actor .*ErrorActor error.*failed.*"
        "|"
        "The actor.*error.*and all its descendants have failed",
    ):
        await error_actor.check.call()
    # The above check call is undeliverable and might get returned to the client
    # later on. We need to wait for it to be processed.
    await asyncio.sleep(5)

    await proc.stop()


@pytest.mark.parametrize(
    "error_actor_cls",
    [ErrorActor, SyncErrorActor],
)
@isolate_in_subprocess
async def test_process_exit_handling(error_actor_cls) -> None:
    """Test that process exit triggers supervision errors.

    This test verifies that both synchronous and asynchronous methods
    that exit the process trigger supervision errors properly.
    """
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    # This test doesn't work with the fake local proc mesh, because it exits
    # the process.
    proc = spawn_procs_on_this_host({"gpus": 1})
    error_actor = proc.spawn("error", error_actor_cls)

    base_match = "Endpoint call {}\\(\\) failed, (The actor .*error.* and all its descendants have failed|actor mesh is stopped due to proc mesh shutdown)"
    # The call should raise a SupervisionError
    with pytest.raises(
        SupervisionError,
        match=base_match.format("error.exit_process"),
    ):
        await error_actor.exit_process.call_one()

    # Subsequent calls should fail with a health state error
    with pytest.raises(
        RuntimeError,
        match="failure on mesh .*error.* at rank 0 with event: "
        "The actor.*ErrorActor error.*and all its descendants have failed"
        "|"
        "The actor.*error.*and all its descendants have failed",
    ):
        await error_actor.check.call()

    await proc.stop()


class StallActor(Actor):
    @endpoint
    async def pid(self) -> int:
        return os.getpid()

    @endpoint
    async def sleep(self, seconds: float) -> str:
        await asyncio.sleep(seconds)
        return "done"


@parametrize_config(use_direct_spawn={False, True})
@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_pending_call_survives_transient_process_stall() -> None:
    """A pending call survives a worker pause beyond the former monitor timeout."""
    faults = []
    monarch.actor.unhandled_fault_hook = lambda failure: faults.append(failure.report())
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("stalled", StallActor)
    pid = await actor.pid.call_one()
    call = asyncio.ensure_future(actor.sleep.call_one(15.0))
    await asyncio.sleep(1)
    # SIGSTOP/SIGCONT simulate a frozen Proc by pausing and resuming all its threads.
    os.kill(pid, signal.SIGSTOP)
    try:
        await asyncio.sleep(15)
        assert not call.done(), "a frozen worker must not end a pending call"
    finally:
        os.kill(pid, signal.SIGCONT)

    assert await asyncio.wait_for(call, timeout=30) == "done"
    assert await actor.pid.call_one() == pid
    assert faults == []
    await proc.stop()


@parametrize_config(use_direct_spawn={False, True})
@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_stop_proc_mesh_after_its_process_is_killed() -> None:
    """Stopping a proc mesh whose process was killed finishes promptly, well
    within the data supervision timeout after which the owner learns of the
    lost actor."""
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("killed", StallActor)
    pid = await actor.pid.call_one()
    os.kill(pid, signal.SIGKILL)
    await asyncio.sleep(1)
    await asyncio.wait_for(proc.stop(), timeout=15)


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_proc_stop_does_not_wait_for_actor_readiness() -> None:
    monarch.actor.unhandled_fault_hook = lambda failure: None
    with configured(use_direct_spawn=True):
        proc = spawn_procs_on_this_host({"gpus": 1})
        pid = await proc.spawn("pid", StallActor).pid.call_one()
        readiness = None
        os.kill(pid, signal.SIGSTOP)
        try:
            actor = cast(ActorMesh[StallActor], proc.spawn("unstarted", StallActor))
            await asyncio.wait_for(actor._created, timeout=5)
            readiness = actor.initialized.as_asyncio()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(readiness), timeout=0.1)
        finally:
            os.kill(pid, signal.SIGKILL)

        try:
            await asyncio.wait_for(proc.stop(), timeout=15)
        finally:
            if readiness is not None:
                readiness.cancel()
                try:
                    await readiness
                except asyncio.CancelledError:
                    pass


class FaultActor(Actor):
    # This will dereference a null pointer and crash the process
    # This should also kill the ProcAgent, rendering it unresponsive.
    # In this case, actor mesh should still return a SupervisionError,
    # and proc_mesh.stop() should still work, albeit it will do nothing
    # because all the processes should be dead already.
    @endpoint
    def sigsegv(self) -> None:
        ctypes.string_at(0)

    # Simple endpoint that should succeed.
    @endpoint
    def check(self) -> None:
        return None


@pytest.mark.timeout(180)
@isolate_in_subprocess
async def test_sigsegv_handling():
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    hosts = this_host()
    procs = hosts.spawn_procs({"gpus": 2})
    actor = procs.spawn("fault", FaultActor)

    # Make sure the actor is healthy first
    await actor.check.call()

    with pytest.raises(
        SupervisionError,
        match="Actor .* and all its descendants have failed",
    ):
        await actor.sigsegv.call()

    # Check that a second call still fails and doesn't hang.
    with pytest.raises(
        RuntimeError,
        match="failure on mesh.*fault.*with event.*|"
        "The actor.*fault.*and all its descendants have failed",
    ):
        await actor.check.call()

    # Check that proc_mesh.stop() still works, even though the processes are dead.
    # It should check for the procs status without trying to kill them again.
    await procs.stop()

    # Re-spawn on the same host mesh should work.
    procs = hosts.spawn_procs({"gpus": 2})
    actor = procs.spawn("fault", FaultActor)

    # Results don't matter, just make sure there's no exception.
    await actor.check.call()


@pytest.mark.parametrize(
    "mesh",
    [spawn_procs_on_fake_host, spawn_procs_on_this_host],
    ids=["local_proc_mesh", "proc_mesh"],
)
@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_supervision_with_proc_mesh_stopped(mesh) -> None:
    monarch.actor.unhandled_fault_hook = lambda failure: None
    proc = mesh({"gpus": 1})
    actor_mesh = proc.spawn("healthy", HealthyActor)

    await actor_mesh.check.call()

    await proc.stop()

    # new call should fail with check of health state of actor mesh
    # after the proc mesh is stopped, the actor mesh is also stopped, and
    # the ProcAgent is no longer reachable.
    with pytest.raises(
        SupervisionError,
        match="Endpoint call healthy.check\\(\\) failed, Actor.*healthy.*is "
        "unhealthy with reason:.*timeout waiting for response from host mesh agent for"
        "|actor mesh is stopped due to proc mesh shutdown"
        "|The actor .* and all its descendants have failed"
        "|Supervision event: actor .* has status:",
    ):
        await actor_mesh.check.call()

    # proc mesh cannot spawn new actors anymore
    with pytest.raises(RuntimeError, match="`ProcMesh` has already been stopped"):
        await proc.spawn("immediate", Intermediate).initialized


class Printer(Actor):
    @endpoint
    async def print(self, content: str) -> None:
        print(f"{content}", flush=True)


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_actor_mesh_stop() -> None:
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = this_host().spawn_procs(per_host={"gpus": 2})
    am_1 = pm.spawn("printer", Printer)
    am_2 = pm.spawn("printer2", Printer)
    await am_1.print.call("hello 1")
    await cast(ActorMesh, am_1).stop()

    # This will generate an undeliverable message from the client to the printer
    # actor, and thus would cause the client to hit unhandled_fault_hook. We
    # ignore that so we can make sure a case with an actor mesh ref would get
    # the right error message.
    with pytest.raises(
        SupervisionError,
        match=r"(?s)(The actor|Supervision event: actor) .* (and all its descendants have failed|has status:).*stopped",
    ):
        await am_1.print.call("hello 2")

    # An independent actor mesh should be fine.
    await am_2.print.call("hello 3")

    await pm.stop()


# TODO - re-enable after resolving T232206970
@pytest.mark.oss_skip
@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_supervision_with_sending_error() -> None:
    # This test doesn't want the client process to crash during testing.
    errors = []

    def fault_hook(failure):
        print(f"Fault hook called with {failure}")
        errors.append(str(failure))

    monarch.actor.unhandled_fault_hook = fault_hook
    with configured(
        # Messages of length > this will cause a send error and a returned
        # undeliverable.
        codec_max_frame_length=50000000,
        # Limit retries for sending before giving up.
        message_delivery_timeout="5sec",
    ):
        proc = spawn_procs_on_this_host({"gpus": 1})
        actor_mesh = proc.spawn("healthy", HealthyActor)

        await actor_mesh.check.call()

        # send a small payload to trigger success
        await actor_mesh.check_with_payload.call(payload="a")

        # The host mesh agent sends or the proc mesh agent sends might break.
        # Either case is an error that tells us that the send failed.
        error_msg_regx = (
            "Actor .* is unhealthy with reason|"
            "The actor .* and all its descendants have failed|"
            "actor mesh is stopped due to proc mesh shutdown"
        )

        # send a large payload to trigger send timeout error
        error_msg = (
            r"Endpoint call healthy\.check_with_payload\(\) failed, " + error_msg_regx
        )
        # The returned exception here is about a timeout reaching the host,
        # but it is actually a send error, and the remote actor is healthy.
        # The unhandled_fault_hook is called first with a real send error,
        # which would normally crash the process, tested below.
        with pytest.raises(SupervisionError, match=error_msg):
            await actor_mesh.check_with_payload.call(payload="a" * 55000000)

        await proc.stop()

    # The global python actor __supervise__ hook should be called with the
    # failure containing the send error.
    assert len(errors) >= 1
    oversized_error = next(
        (
            error
            for error in errors
            if re.search(
                "rejecting oversize frame: len=[0-9]+ > max=50000000.*CODEC_MAX_FRAME_LENGTH",
                error,
                flags=re.MULTILINE,
            )
        ),
        None,
    )
    assert oversized_error is not None
    error_msg = oversized_error
    # Make sure the error contains a few key things:
    # * Message from client was undeliverable
    #   * destination could be multiple actors like agent, healthy, etc. because all pending messages are sent back
    # * Reason was the message was too big.
    # In the future, it would be even better to deliver back to the receiver
    # of the endpoint. That way, the endpoint itself could raise this exception,
    # rather than hitting a general undeliverable endpoint.
    # This would require Undeliverable to know about a specific return channel.
    assert "MeshFailure" in error_msg
    assert "RootClientActor" in error_msg
    # Top line is one of:
    #   `undeliverable message to {dest}` (DeliveryFailure, no
    #     OPERATION_ENDPOINT — see UE-3 in
    #     hyperactor/src/mailbox/undeliverable.rs).
    #   `undeliverable message for {operation} ({adverb})`
    #     (when OPERATION_ENDPOINT is present).
    # Both are valid here: pending messages of mixed shapes flush back
    # to the client when the receiver session breaks. Match either.
    assert re.search(
        r"undeliverable message (to|for) .*client",
        error_msg,
        flags=re.DOTALL,
    )


@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_slice_supervision() -> None:
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = spawn_procs_on_this_host({"gpus": 4})
    healthy_mesh = pm.spawn("healthy", HealthyActor)
    error_mesh = pm.spawn("error", ErrorActor)
    slice_1 = error_mesh.slice(gpus=slice(2, 4))
    slice_2 = error_mesh.slice(gpus=2)
    slice_3 = error_mesh.slice(gpus=3)

    match = (
        "Actor .* is unhealthy with reason:|"
        "The actor .* and all its descendants have failed"
    )
    print("before slice_3 fail")
    # Trigger supervision error on gpus=3
    with pytest.raises(SupervisionError, match=match):
        await slice_3.fail_with_supervision_error.call()

    print("before error_mesh.check")
    # Mesh containing all gpus is unhealthy
    with pytest.raises(SupervisionError, match=match):
        await error_mesh.check.call()

    print("before slice_3.check")
    # Slice containing only gpus=3 is unhealthy
    with pytest.raises(
        RuntimeError,
        match="failure on mesh.*error.*at rank 3 with event: Supervision event: actor.*ErrorActor error.* failed|"
        "The actor.*error.*and all its descendants have failed",
    ):
        await slice_3.check.call()

    print("before slice_1.check")
    # Slice containing gpus=3 is unhealthy
    with pytest.raises(RuntimeError, match=match):
        await slice_1.check.call()

    print("before slice_2.check")
    # Slice not containing gpus=3 is healthy
    check = await slice_2.check.call()
    for _, item in check.items():
        assert item == "this is a healthy check"

    print("before healthy_mesh.check")
    # Other actor mesh on the same proc mesh is healthy
    check = await healthy_mesh.check.call()
    for _, item in check.items():
        assert item == "this is a healthy check"

    await pm.stop()


@pytest.mark.timeout(30)
@pytest.mark.skipif(sys.platform != "linux", reason="linux-only")
@isolate_in_subprocess
async def test_mesh_slices_inherit_parent_errors() -> None:
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = spawn_procs_on_this_host({"gpus": 4})
    error_mesh = pm.spawn("error", ErrorActor)
    slice_1 = error_mesh.slice(gpus=slice(2, 4))

    # Trigger supervision error on root gpu=3 via the parent slice.
    # We induce the failure on rank=3 alone because this ensures that are no
    # races between the various failures and the subsequent call to the sliced mesh.
    with pytest.raises(SupervisionError):
        await slice_1.fail_with_supervision_error.call(rank=3)

    # Newly created child slice containing root gpu=3 is unhealthy.
    slice_2 = slice_1.slice(gpus=1)
    with pytest.raises(SupervisionError):
        await slice_2.check.call()

    # Newly created slice containing gpu=1 is healthy
    slice_3 = error_mesh.slice(gpus=1)
    check = await slice_3.check.call()
    for _, item in check.items():
        assert item == "this is a healthy check"

    await pm.stop()


class ErrorActorWithSupervise(ErrorActor):
    def __init__(self, proc_mesh: ProcMesh, should_handle: bool = True) -> None:
        super().__init__()
        self.mesh = proc_mesh.spawn("error_actor", ErrorActor)
        self.failures = []
        self.faulted = asyncio.Event()
        self.should_handle = should_handle
        # Number of supervise callbacks expected before ``faulted`` fires.
        # Tests that trigger concurrent failures raise this before waiting.
        self.expected_failures = 1

    @endpoint
    async def self_fail(self) -> None:
        """Fails this actor with a graceful error that causes the actor to stop"""
        raise ActorFailureError("Simulated actor failure for supervision testing")

    @endpoint
    async def self_ungraceful_fail(self) -> None:
        """Fails this actor with an ungraceful error that runs no cleanup.
        The controller actor on this process will be unreachable, and users
        of any sub-actors owned by this one should observe that"""
        os._exit(1)

    @endpoint
    async def stop_subworker(self) -> None:
        """Stop the inner actor this one owns"""
        # pyrefly: ignore [missing-attribute]
        await self.mesh.stop()

    @endpoint
    async def subworker_fail(self, sleep: float | None = None) -> None:
        """Fails the sub-actors this actor owns"""
        await self.mesh.check.call()
        try:
            # This should cause a SupervisionError to get raised.
            await self.mesh.fail_with_supervision_error.call()
        except SupervisionError:
            # We suppress this because __supervise__ will get called, we want
            # to make sure to test the v1 API.
            if sleep is not None:
                await asyncio.sleep(sleep)
            return
        raise AssertionError(
            "Should never get here, SupervisionError should be raised by the above call"
        )

    @endpoint
    async def subworker_fail_on_mesh_ref(self, mesh: ErrorActor) -> None:
        # Failures on a passed in ref should go to the owning actor, *not* the
        # current actor.
        await mesh.check.call()
        try:
            # This should cause a SupervisionError to get raised.
            await mesh.fail_with_supervision_error.call()
        except SupervisionError:
            # We suppress this because __supervise__ will get called, we want
            # to make sure to test the v1 API.
            return
        raise AssertionError(
            "Should never get here, SupervisionError should be raised by the above call"
        )

    @endpoint
    async def get_mesh(self) -> ErrorActor:
        return self.mesh

    @endpoint
    async def subworker_broadcast_fail(self, expected: int = 1) -> None:
        self.expected_failures = expected
        self.mesh.check.broadcast()
        # When not awaiting the result of an endpoint which experiences a
        # failure, it should still propagate back to __supervise__.
        self.mesh.fail_with_supervision_error.broadcast()
        # Wait until every expected supervise callback has arrived, so
        # ``get_failures`` sees the full set.
        await asyncio.wait_for(self.faulted.wait(), timeout=30)

    @endpoint
    async def wait_for_failures(self, expected: int) -> None:
        """Wait until ``__supervise__`` has seen ``expected`` failures, since it
        runs after the failures arrive and may lag behind other endpoints."""
        self.expected_failures = expected
        if len(self.failures) < expected:
            self.faulted.clear()
            await asyncio.wait_for(self.faulted.wait(), timeout=30)

    @endpoint
    async def get_failures(self) -> list[str]:
        # MeshFailure is not picklable, so we convert it to a string.
        return [str(f) for f in self.failures]

    @endpoint
    async def get_failure_mesh_names(self) -> tuple[str, list[str]]:
        """Wait for a failure, then return the owned mesh's name and the
        ``mesh_name`` of every failure observed so far."""
        await asyncio.wait_for(self.faulted.wait(), timeout=30)
        mesh_name = await cast(ActorMesh[ErrorActor], self.mesh)._name
        return mesh_name, [f.mesh_name for f in self.failures]

    @endpoint
    async def kill_nest(self) -> None:
        pids = await self.mesh.get_pid.call()
        # Kill the actors directly, make sure we get an error.
        for _, pid in pids:
            os.kill(pid, 9)

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.failures.append(failure)
        if len(self.failures) >= self.expected_failures:
            self.faulted.set()
        # Returning true suppresses the error.
        return self.should_handle


class AsyncErrorActorWithSupervise(ErrorActorWithSupervise):
    """Variant of `ErrorActorWithSupervise` with `async def __supervise__`.

    Used to verify that an asynchronous user-defined `__supervise__` is awaited
    on the actor's asyncio event loop -- the same loop endpoints run on.
    """

    def __init__(self, proc_mesh: ProcMesh, should_handle: bool = True) -> None:
        super().__init__(proc_mesh, should_handle)
        self.endpoint_loop_id: Optional[int] = None
        self.supervise_loop_id: Optional[int] = None

    @endpoint
    async def record_endpoint_loop(self) -> None:
        self.endpoint_loop_id = id(asyncio.get_running_loop())

    @endpoint
    async def get_loop_ids(self) -> tuple[Optional[int], Optional[int]]:
        return (self.endpoint_loop_id, self.supervise_loop_id)

    # pyre-ignore[15]: intentionally overrides the sync base with `async def`
    # to exercise the async `__supervise__` dispatch path.
    async def __supervise__(self, failure: MeshFailure) -> bool:
        # Awaiting here proves we are running on a real asyncio loop, not
        # dispatched synchronously on the tokio task.
        await asyncio.sleep(0)
        self.supervise_loop_id = id(asyncio.get_running_loop())
        self.failures.append(failure)
        if len(self.failures) >= self.expected_failures:
            self.faulted.set()
        return self.should_handle


class RaisingSyncSuperviseActor(ErrorActorWithSupervise):
    """Variant whose sync `__supervise__` raises, to verify the exception
    chains into `ErrorDuringHandlingSupervision` for the client."""

    SUPERVISE_MESSAGE = "boom from sync supervise"

    def __supervise__(self, failure: MeshFailure) -> bool:
        raise RuntimeError(self.SUPERVISE_MESSAGE)


class RaisingAsyncSuperviseActor(ErrorActorWithSupervise):
    """Async counterpart of `RaisingSyncSuperviseActor`."""

    SUPERVISE_MESSAGE = "boom from async supervise"

    # pyre-ignore[15]: intentionally overrides the sync base with `async def`.
    async def __supervise__(self, failure: MeshFailure) -> bool:
        await asyncio.sleep(0)
        raise RuntimeError(self.SUPERVISE_MESSAGE)


class CancelledSuperviseActor(ErrorActorWithSupervise):
    """Variant whose `__supervise__` awaits a cancelled future, so it raises
    `CancelledError` without its task being cancelled."""

    SUPERVISE_MESSAGE = "CancelledError"

    # pyrefly: ignore [bad-override]
    async def __supervise__(self, failure: MeshFailure) -> bool:
        fut = asyncio.get_running_loop().create_future()
        fut.cancel()
        await fut
        return True


class BlockingSuperviseActor(ErrorActorWithSupervise):
    """`__supervise__` waits until `release` is called on the same actor."""

    def __init__(self, proc_mesh: ProcMesh, should_handle: bool = True) -> None:
        super().__init__(proc_mesh, should_handle)
        self.supervising = asyncio.Event()
        self.released = asyncio.Event()

    @endpoint
    async def wait_supervising(self) -> None:
        await asyncio.wait_for(self.supervising.wait(), timeout=30)

    @endpoint
    async def release(self) -> None:
        self.released.set()

    @endpoint
    async def wait_faulted(self) -> None:
        await asyncio.wait_for(self.faulted.wait(), timeout=30)

    # pyrefly: ignore [bad-override]
    async def __supervise__(self, failure: MeshFailure) -> bool:
        self.supervising.set()
        await self.released.wait()
        return super().__supervise__(failure)


class BusySuperviseActor(Actor):
    """Sync actor that records the order in which its endpoints and
    `__supervise__` run."""

    def __init__(self, proc_mesh: ProcMesh) -> None:
        self.mesh = proc_mesh.spawn("error_actor", SyncErrorActor)
        self.events: list[str] = []

    @endpoint
    def trigger_subworker_fail(self) -> None:
        self.mesh.fail_with_supervision_error.broadcast()

    @endpoint
    def busy(self, seconds: float) -> None:
        time.sleep(seconds)
        self.events.append("busy")

    @endpoint
    def get_events(self) -> list[str]:
        return self.events

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.events.append("supervise")
        return True


class AsyncBusySuperviseActor(Actor):
    """Async counterpart of `BusySuperviseActor`, whose `busy` blocks without
    awaiting, so only `_dispatch_loop`'s `CallbacksPending` yield lets
    `__supervise__` run between messages."""

    def __init__(self, proc_mesh: ProcMesh) -> None:
        self.mesh = proc_mesh.spawn("error_actor", SyncErrorActor)
        self.events: list[str] = []

    @endpoint
    async def trigger_subworker_fail(self) -> None:
        self.mesh.fail_with_supervision_error.broadcast()

    @endpoint
    async def busy(self, seconds: float) -> None:
        time.sleep(seconds)
        self.events.append("busy")

    @endpoint
    async def get_events(self) -> list[str]:
        return self.events

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.events.append("supervise")
        return True


@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_supervise_callback_handled():
    pm = spawn_procs_on_this_host({"gpus": 4})
    # TODO: When using the same proc mesh for both, it occasionally fails with:
    # RuntimeError: error while spawning actor error_actor_1v4bMhugCu1q: failed ranks: [0, 2, 3]
    second_mesh = spawn_procs_on_this_host({"gpus": 4})
    supervisor = pm.spawn("supervisor", ErrorActorWithSupervise, second_mesh)

    await supervisor.subworker_fail.call()
    # Time out here, within the test timeout, so the subprocess reports it.
    await asyncio.wait_for(
        supervisor.slice(gpus=0).wait_for_failures.call_one(1), timeout=10
    )
    result = await supervisor.get_failures.call()
    result = [f for _, f in result]
    assert len(result) == 4
    # We only need to check one of the 4 supervisor actors.
    r = result[0]
    # Supervision events may arrive out of order or be coalesced,
    # so we just check that we got at least one event and that every
    # event we did receive is well-formed.
    assert len(r) >= 1, f"expected at least one supervision event, got {len(r)}"
    for msg in r:
        assert "MeshFailure" in msg
        assert "error_actor" in msg

    await pm.stop()
    await second_mesh.stop()


@parametrize_config(use_direct_spawn={False, True})
@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_supervise_failure_mesh_name_matches_owned_mesh() -> None:
    """``MeshFailure.mesh_name`` identifies the failed owned mesh by its
    ``_name`` on both the managed and the data-backed spawn paths."""
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", ErrorActorWithSupervise, second_mesh)

    await supervisor.subworker_fail.call_one()
    mesh_name, failure_names = await supervisor.get_failure_mesh_names.call_one()

    assert "error_actor" in mesh_name
    assert failure_names, "expected at least one supervision event"
    assert all(name == mesh_name for name in failure_names), (
        f"every failure should name the owned mesh {mesh_name!r}, got {failure_names}"
    )

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_async_supervise_callback_handled():
    """`async def __supervise__` runs on the same asyncio loop as endpoints."""
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", AsyncErrorActorWithSupervise, second_mesh)

    await supervisor.record_endpoint_loop.call()
    await supervisor.subworker_fail.call()
    await asyncio.wait_for(supervisor.wait_for_failures.call_one(1), timeout=10)

    result = await supervisor.get_failures.call()
    result = [f for _, f in result]
    assert len(result) == 1
    assert len(result[0]) >= 1, (
        f"expected at least one supervision event, got {len(result[0])}"
    )
    for msg in result[0]:
        assert "MeshFailure" in msg
        assert "error_actor" in msg

    loop_ids = await supervisor.get_loop_ids.call()
    for _, (endpoint_id, supervise_id) in loop_ids:
        assert endpoint_id is not None, "endpoint loop id was not recorded"
        assert supervise_id is not None, "supervise loop id was not recorded"
        assert endpoint_id == supervise_id, (
            f"async __supervise__ must run on the same asyncio loop as "
            f"endpoints: endpoint={endpoint_id} supervise={supervise_id}"
        )

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_supervise_callback_without_await_handled():
    pm = spawn_procs_on_this_host({"gpus": 4})
    # TODO: When using the same proc mesh for both, it occasionally fails with:
    # RuntimeError: error while spawning actor error_actor_1v4bMhugCu1q: failed ranks: [0, 2, 3]
    second_mesh = spawn_procs_on_this_host({"gpus": 4})
    supervisor = pm.spawn("supervisor", ErrorActorWithSupervise, second_mesh)

    await supervisor.subworker_broadcast_fail.call()
    result = await supervisor.get_failures.call()
    result = [f for _, f in result]
    assert len(result) == 4
    # We only need to check one of the 4 supervisor actors.
    r = result[0]
    # Supervision events may arrive out of order or be coalesced,
    # so we just check that we got at least one event and that every
    # event we did receive is well-formed.
    assert len(r) >= 1, f"expected at least one supervision event, got {len(r)}"
    for msg in r:
        assert "MeshFailure" in msg
        assert "error_actor" in msg

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(30)
@pytest.mark.skipif(sys.platform != "linux", reason="linux-only")
@isolate_in_subprocess
async def test_supervise_callback_with_mesh_ref():
    # Ensure that supervision events go to the
    pm = spawn_procs_on_this_host({"gpus": 1})
    # TODO: When using the same proc mesh for both, it occasionally fails with:
    # RuntimeError: error while spawning actor error_actor_1v4bMhugCu1q: failed ranks: [0, 2, 3]
    second_mesh = spawn_procs_on_this_host({"gpus": 4})
    supervisor = pm.spawn("supervisor", ErrorActorWithSupervise, second_mesh)
    supervisor2 = pm.spawn("supervisor2", ErrorActorWithSupervise, second_mesh)
    error_actor_mesh = await supervisor2.get_mesh.call_one()

    # Call on a mesh that is not owned by that supervisor actor.
    await supervisor.subworker_fail_on_mesh_ref.call(error_actor_mesh)
    # Failures should go to supervisor2 since it's the owner of the failing mesh
    # ref. None should go to "supervisor" because its owned actors weren't used
    # and didn't fail.
    results1 = await supervisor.get_failures.call()
    results1 = [f for _, f in results1]
    # One supervisor, 0 events.
    assert len(results1) == 1
    assert len(results1[0]) == 0

    # The nested mesh of actors also has 4 dimensions.
    await supervisor2.wait_for_failures.call(4)
    results2 = await supervisor2.get_failures.call()
    results2 = [f for _, f in results2]
    assert len(results2) == 1
    # We only need to check one of the supervisor actors.
    r = results2[0]
    assert len(r) == 4

    # Supervision events may arrive out of order; check that each rank
    # appears somewhere in the list.
    for rank in range(len(r)):
        assert any(f"crashed_ranks=[{rank}]" in msg for msg in r), (
            f"rank={rank} not found in any message"
        )
    for msg in r:
        assert "MeshFailure" in msg
        assert "error_actor" in msg

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_supervise_callback_when_procs_killed():
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 4})
    supervisor = pm.spawn("supervisor", ErrorActorWithSupervise, second_mesh)

    await supervisor.subworker_broadcast_fail.call(expected=4)
    result = await supervisor.get_failures.call()
    result = [f for _, f in result]
    assert len(result) == 1
    result = result[0]
    # The nested mesh of actors also has 4 dimensions.
    assert len(result) == 4

    # Supervision events may arrive out of order; check that each rank
    # appears somewhere in the list.
    for rank in range(len(result)):
        assert any(f"crashed_ranks=[{rank}]" in msg for msg in result), (
            f"rank={rank} not found in any message"
        )
    for msg in result:
        assert "MeshFailure" in msg
        assert "error_actor" in msg

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(30)
@isolate_in_subprocess
async def test_supervise_callback_unhandled():
    # This test doesn't want the client process to crash during testing.
    monarch.actor.unhandled_fault_hook = lambda failure: None
    # This test handles none of the supervision errors, and ensures they make their
    # way back to the client.
    pm = spawn_procs_on_this_host({"gpus": 1})
    # TODO: When using the same proc mesh for both, it occasionally fails with:
    # RuntimeError: error while spawning actor error_actor_1v4bMhugCu1q: failed ranks: [0, 2, 3]
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn(
        "supervisor", ErrorActorWithSupervise, second_mesh, should_handle=False
    )

    message = re.compile(
        r"The actor.*error_actor.*and all its descendants have failed",
        re.DOTALL,
    )
    # Note that __supervise__ will not get called until the next message
    # can be processed. If __supervise__ isn't called before the endpoint returns,
    # it won't be seen as a failure. Add the additional sleep so the actor can
    # handle the supervision message to propagate it.
    # Calling a second endpoint would also raise the same message.
    with pytest.raises(SupervisionError, match=message):
        await supervisor.subworker_fail.call(sleep=15)

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "actor_cls",
    [RaisingSyncSuperviseActor, RaisingAsyncSuperviseActor, CancelledSuperviseActor],
    ids=["sync", "async", "cancelled"],
)
@isolate_in_subprocess
async def test_supervise_callback_raising(actor_cls):
    """A `__supervise__` that raises chains into `ErrorDuringHandlingSupervision`
    and propagates to the client as a `SupervisionError` regardless of whether
    the user method is sync or async."""
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", actor_cls, second_mesh)

    with pytest.raises(SupervisionError) as exc_info:
        await supervisor.subworker_fail.call(sleep=15)
    report = str(exc_info.value)
    assert actor_cls.SUPERVISE_MESSAGE in report, (
        f"expected supervise exception message in report, got: {report}"
    )

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_supervise_does_not_block_actor():
    """While `__supervise__` is pending, the actor keeps handling messages,
    including the one that lets `__supervise__` finish."""
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", BlockingSuperviseActor, second_mesh)

    await supervisor.subworker_fail.call()
    await supervisor.wait_supervising.call()
    result = await supervisor.get_failures.call()
    assert [f for _, f in result] == [[]]

    await supervisor.release.call()
    await supervisor.wait_faulted.call()
    result = await supervisor.get_failures.call()
    assert len([f for _, f in result][0]) >= 1

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_pending_supervise_cancelled_on_stop():
    """Stopping an actor whose `__supervise__` is pending cancels it rather
    than waiting for it or propagating the failure."""
    faults = []
    monarch.actor.unhandled_fault_hook = faults.append
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", BlockingSuperviseActor, second_mesh)

    await supervisor.subworker_fail.call()
    await supervisor.wait_supervising.call()
    await cast(ActorMesh[BlockingSuperviseActor], supervisor).stop()
    await asyncio.sleep(2)
    assert faults == []

    await pm.stop()
    await second_mesh.stop()


@pytest.mark.timeout(60)
@pytest.mark.parametrize(
    "actor_cls", [BusySuperviseActor, AsyncBusySuperviseActor], ids=["sync", "async"]
)
@isolate_in_subprocess
async def test_supervise_not_starved_by_sync_endpoints(
    actor_cls: type[BusySuperviseActor] | type[AsyncBusySuperviseActor],
):
    """A backlog of endpoints that never yield lets `__supervise__` run between
    messages instead of delaying it until the backlog drains: the sync driver
    runs control first, and an async actor's `_dispatch_loop` yields while a
    callback is pending."""
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    supervisor = pm.spawn("supervisor", actor_cls, second_mesh)

    await supervisor.trigger_subworker_fail.call()
    num_busy = 200
    for _ in range(num_busy):
        supervisor.busy.broadcast(0.05)
    result = await supervisor.get_events.call()
    events = [e for _, e in result][0]
    assert events.count("busy") == num_busy
    assert "supervise" in events, f"__supervise__ never ran: {events}"
    busy_after = events[events.index("supervise") :].count("busy")
    assert busy_after > 0, "__supervise__ only ran after the backlog drained"

    await pm.stop()
    await second_mesh.stop()


@parametrize_config(use_direct_spawn={False, True}, supervision_watchdog_timeout={"2s"})
@pytest.mark.timeout(180)
@isolate_in_subprocess
async def test_actor_mesh_supervision_controller_dead() -> None:
    """Tests what happens when the owner of an actor crashes ungracefully, and
    another proc has a ref to that actor. That actor should stop and the ref
    should get a supervision error"""
    monarch.actor.unhandled_fault_hook = lambda failure: None
    pm = spawn_procs_on_this_host({"gpus": 1})
    second_mesh = spawn_procs_on_this_host({"gpus": 1})
    wrapper_mesh = pm.spawn("wrapper", ErrorActorWithSupervise, second_mesh)
    inner_mesh = await wrapper_mesh.get_mesh.call_one()
    # First, stop the inner actors. We do this so we can guarantee both
    # the wrapper and inner has exited.
    await wrapper_mesh.stop_subworker.call()

    # Cause a hard crash to make the controller unreachable.
    # This will deliver a supervision event to the client which is ignored
    # by the no-op fault hook.
    with pytest.raises(SupervisionError):
        await wrapper_mesh.self_ungraceful_fail.call_one()

    # The inner mesh should not be reachable, and have a good error message
    # explaining the problem. This will take as long as SUPERVISION_WATCHDOG_TIMEOUT
    # because that is how long we wait before assuming the controller is dead.
    with pytest.raises(
        SupervisionError,
        match=(
            "error_actor.*has status|stopped by client"
            if get_global_config()["use_direct_spawn"]
            else "timed out reaching controller.*for mesh error_actor"
        ),
    ):
        await inner_mesh.check.call()

    await pm.stop()
    await second_mesh.stop()


class AbortActor(Actor):
    @endpoint
    def abort(self, reason: Optional[str] = None) -> None:
        context().actor_instance.abort(reason)


@pytest.mark.timeout(60)
@pytest.mark.parametrize("reason", [None, "test abort reason"])
@isolate_in_subprocess
async def test_actor_abort(reason) -> None:
    fut: asyncio.Future[str] = asyncio.Future()
    actor_errors: list[Exception | None] = []
    abort_errors: list[SupervisionError] = []

    def make_fault_hook(
        future: asyncio.Future[str],
    ):
        loop = asyncio.get_running_loop()

        def fault_hook(failure: MeshFailure) -> None:
            report = failure.report()
            if "AbortActor" in report:
                actor_errors.append(failure.actor_error)
                abort_errors.append(failure.error)
                loop.call_soon_threadsafe(future.set_result, report)

        return fault_hook

    monarch.actor.unhandled_fault_hook = make_fault_hook(fut)
    pm = this_host().spawn_procs({"gpus": 1})
    actor = pm.spawn("abort", AbortActor)
    # A self-aborting endpoint can race its successful response with the
    # supervision event for the same abort.
    try:
        await actor.abort.call(reason)
    except SupervisionError as e:
        assert e.__cause__ is None

    assert "actor explicitly aborted due to:" in await fut
    assert actor_errors == [None]
    assert [type(e) for e in abort_errors] == [SupervisionError]
    if reason is None:
        assert "no reason provided" in await fut
    else:
        assert reason in await fut

    await pm.stop()


@pytest.mark.timeout(500)
@isolate_in_subprocess
async def test_gil_stall():
    """Test that many concurrent actor calls don't cause GIL stall issues.

    This test spawns actors and sends many concurrent requests while
    simultaneously holding the GIL in a background thread to simulate
    GIL contention. This verifies that the actor system doesn't deadlock
    when the GIL is held for extended periods.

    We use the Rust hold_gil_for_test function because Python code releases
    the GIL periodically (every sys.getswitchinterval() seconds). Rust's
    Python::with_gil with thread::sleep holds the GIL continuously.
    """
    # Set environment variables for actor/proc state polling intervals
    os.environ["HYPERACTOR_MESH_GET_ACTOR_STATE_MAX_IDLE"] = "1s"
    os.environ["HYPERACTOR_MESH_GET_PROC_STATE_MAX_IDLE"] = "2s"

    def timestamp():
        return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    print(f"[{timestamp()}] spawning the procs", file=sys.stderr)
    pm = spawn_procs_on_this_host({"gpus": 1})
    print(f"[{timestamp()}] spawning the actors", file=sys.stderr)
    supervisor = pm.spawn("error", ErrorActor)
    rets = []

    # Start a background thread that will hold the GIL for 15 seconds
    # after a 2 second delay (to let requests start flowing).
    # This creates GIL contention - without the async GIL_LOCK in monarch_with_gil,
    # multiple tokio workers would block simultaneously on Python::with_gil,
    # starving the runtime. With GIL_LOCK, only one tokio task blocks at a time
    # while others await the async mutex.
    hold_gil_for_test(delay_secs=2.0, hold_secs=15.0)

    print(f"[{timestamp()}] start sending requests", file=sys.stderr)

    for i in range(0, 600):
        rets.append(supervisor.concurrent_check.call(i))
    print(f"[{timestamp()}] all requests are sent", file=sys.stderr)
    gather_start = time.time()
    await asyncio.gather(*rets)
    gather_end = time.time()
    print(
        f"[{timestamp()}] all requests completed, gathering took {gather_end - gather_start:.3f} seconds",
        file=sys.stderr,
    )
    await pm.stop()


@pytest.mark.skip(
    reason="flaky: race between panic_flag.signal_panic and Aborted path produces inconsistent error message format"
)
@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_controller_controller_error():
    """Tests that errors on actors spawned from the ControllerController don't
    make it unavailable"""
    actor_1 = get_or_spawn_controller("actor_1", ErrorActor).get()
    actor_1.check.call_one().get()
    actor_2 = get_or_spawn_controller("actor_2", ErrorActor).get()
    actor_2.check.call_one().get()
    # Trigger a supervision error that will propagate to the owner (the controller-controller).
    # We get an exception here too as a subscriber, which we will ignore.
    with pytest.raises(SupervisionError):
        actor_1.fail_with_supervision_error.call_one().get()

    # Make sure the error message includes what originally happened.
    with pytest.raises(ActorError) as error:
        get_or_spawn_controller("actor_1", ErrorActor).get()
    error.match("Failure on actor_1")
    error.match("Simulated actor failure for supervision testing")

    # Verify that the other actor is still reachable.
    # Note that we cannot spawn new actors on a proc mesh that has prior supervision
    # events at the moment, so we have to use a pre-existing one.
    actor_2.check.call_one().get()


def _subprocess_fault_hook_called_once(marker_path: str) -> None:
    """Subprocess helper: sets a fault hook that counts invocations and raises,
    then triggers a supervision error. Writes the invocation count to marker_path."""
    call_count = 0

    def counting_hook(failure):
        nonlocal call_count
        call_count += 1
        # Write count after each invocation so the parent can inspect it.
        with open(marker_path, "w") as f:
            f.write(str(call_count))
        raise RuntimeError("hook raised")

    monarch.actor.unhandled_fault_hook = counting_hook

    proc = this_host().spawn_procs({"gpus": 1})
    actor = proc.spawn("error", ErrorActor)
    actor.check.call().get()

    # Trigger supervision error that reaches unhandled_fault_hook.
    with pytest.raises(SupervisionError):
        actor.fail_with_supervision_error.call().get()

    # Give the fault time to propagate back to the client.
    time.sleep(5)


@pytest.mark.timeout(60)
def test_unhandled_fault_hook_called_once() -> None:
    """Regression test: when the fault hook raises, __supervise__ must not
    re-dispatch the event, so the hook is invoked exactly once."""
    import tempfile

    marker = tempfile.NamedTemporaryFile(delete=False, suffix=".txt")
    marker_path = marker.name
    marker.write(b"0")
    marker.close()

    ctx = multiprocessing.get_context("spawn")
    p = ctx.Process(target=_subprocess_fault_hook_called_once, args=[marker_path])
    p.start()
    p.join(30)

    with open(marker_path) as f:
        count = f.read().strip()
    os.unlink(marker_path)
    assert count == "1", (
        f"unhandled_fault_hook should be called exactly once, but was called {count} time(s)"
    )


def _subprocess_unhandled_fault_hook_atexit(marker_path: str) -> None:
    import atexit

    def finalize_file(file: IO[str]) -> None:
        file.write("finalized")
        file.close()

    # Callback which should run even if we get an unhandled fault hook.
    atexit.register(finalize_file, open(marker_path, "w"))

    proc = this_host().spawn_procs({"gpus": 1})
    actor = proc.spawn("error", ErrorActor)
    actor.check.call().get()

    # Trigger supervision error that reaches unhandled_fault_hook.
    with pytest.raises(SupervisionError):
        actor.fail_with_supervision_error.call().get()

    # Wait for the fault to come back before exiting the process. The fault
    # will raise KeyboardInterrupt at some point, but it needs to have a chance
    # to interrupt the interpreter, so don't sleep for the whole time.
    for _ in range(5):
        time.sleep(5)


@pytest.mark.timeout(60)
def test_unhandled_fault_hook_runs_atexit() -> None:
    """Tests that atexit hooks are run in case of an unhandled fault"""
    import tempfile

    marker = tempfile.NamedTemporaryFile(delete=False, suffix=".txt")
    marker_path = marker.name
    marker.write(b"not finalized")
    marker.close()

    ctx = multiprocessing.get_context("spawn")
    p = ctx.Process(target=_subprocess_unhandled_fault_hook_atexit, args=[marker_path])
    p.start()
    p.join(30)
    assert p.exitcode == 1

    # Test that the file got the right contents
    with open(marker_path) as f:
        assert f.read() == "finalized", (
            f"file {marker_path} should have contents 'finalized' if the atexit handlers were run"
        )
    os.unlink(marker_path)


class RecordingClientHooks(ClientHooks):
    """Records and handles the client's failures, and absorbs its
    invalid-reference bounces."""

    def __init__(self) -> None:
        self.failures: list[MeshFailure] = []
        self.bounces = 0

    async def __supervise__(self, failure: MeshFailure) -> bool:
        self.failures.append(failure)
        return True

    def _handle_invalid_reference(self, message: UndeliverableMessageEnvelope) -> bool:
        self.bounces += 1
        return True


def wait_until(condition: Callable[[], object], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out waiting for the condition"
        time.sleep(0.1)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_set_client_hooks() -> None:
    """Client hooks take effect without starting the client: an async
    ``__supervise__`` that returns True keeps the failure from
    ``unhandled_fault_hook``, a ``_handle_invalid_reference`` override receives
    the client's bounces, and ``None`` restores the defaults, including the
    deprecated ``unhandled_fault_hook`` with a warning that does not stop the
    client even under warnings-as-errors."""
    faults: list[MeshFailure] = []

    def record_fault(failure: MeshFailure) -> None:
        faults.append(failure)

    monarch.actor.unhandled_fault_hook = record_fault
    hooks = RecordingClientHooks()
    set_client_hooks(hooks)
    assert actor_mesh_mod._client_context.try_get() is None
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("error", ErrorActor)

    with pytest.raises(SupervisionError):
        actor.fail_with_supervision_error.call_one().get()
    with pytest.raises(SupervisionError):
        actor.check.call_one().get()
    wait_until(lambda: hooks.failures and hooks.bounces)

    # With the default delivery hook, the next bounce fails the client. The
    # client handles failures one at a time, so by then any wrongful pass-on of
    # the first failure would have happened.
    # The client warns on its own thread, which on a free-threaded build does
    # not see this thread's `catch_warnings` context, so set the warning filter
    # and handler for the whole process; the test runs in its own process.
    warned: list[str] = []

    def record_warning(message: Warning | str, *args: object, **kwargs: object) -> None:
        warned.append(str(message))

    warnings.showwarning = record_warning
    warnings.simplefilter("always", FutureWarning)
    set_client_hooks(None)
    with pytest.raises(SupervisionError):
        actor.check.call_one().get()
    wait_until(lambda: faults)
    assert any("unhandled_fault_hook is deprecated" in message for message in warned)
    assert all(fault is not hooks.failures[0] for fault in faults)

    # Under warnings-as-errors, the warning does not keep the hook from running.
    seen = len(faults)
    warnings.simplefilter("error", FutureWarning)
    with pytest.raises(SupervisionError):
        actor.check.call_one().get()
    wait_until(lambda: len(faults) > seen)
    proc.stop().get()


class ExitOnBounceHooks(RecordingClientHooks):
    def _handle_invalid_reference(self, message: UndeliverableMessageEnvelope) -> bool:
        sys.exit(1)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_client_delivery_hook_sys_exit_fails_the_client() -> None:
    """A delivery hook that calls ``sys.exit`` fails the client, so that
    ``__supervise__`` sees the failure, rather than ending the client's event
    loop silently."""
    hooks = ExitOnBounceHooks()
    set_client_hooks(hooks)
    proc = spawn_procs_on_this_host({"gpus": 1})
    actor = proc.spawn("error", ErrorActor)

    with pytest.raises(SupervisionError):
        actor.fail_with_supervision_error.call_one().get()
    with pytest.raises(SupervisionError):
        actor.check.call_one().get()
    wait_until(lambda: len(hooks.failures) >= 2)
    proc.stop().get()


class ExitingClientHooks(ClientHooks):
    def __supervise__(self, failure: MeshFailure) -> bool:
        sys.exit(1)


def _subprocess_client_hook_exits() -> None:
    monarch.actor.unhandled_fault_hook = lambda failure: None
    set_client_hooks(ExitingClientHooks())
    proc = this_host().spawn_procs({"gpus": 1})
    actor = proc.spawn("error", ErrorActor)
    try:
        with pytest.raises(SupervisionError):
            actor.fail_with_supervision_error.call_one().get()
        # Wait for the interrupt in short sleeps, so that it can land.
        for _ in range(5):
            time.sleep(5)
    except KeyboardInterrupt:
        sys.exit(3)


@pytest.mark.timeout(60)
def test_client_hook_sys_exit_exits_the_process() -> None:
    """A ``__supervise__`` hook that calls ``sys.exit`` stops the client and
    interrupts the main thread, rather than ending the client's event loop
    silently."""
    ctx = multiprocessing.get_context("spawn")
    p = ctx.Process(target=_subprocess_client_hook_exits)
    p.start()
    p.join(30)
    assert p.exitcode == 3


def test_set_client_hooks_rejects_other_objects() -> None:
    """``set_client_hooks`` takes only a ``ClientHooks`` or ``None``."""
    with pytest.raises(TypeError, match="takes a ClientHooks or None"):
        # pyrefly: ignore[bad-argument-type]: the wrong type is the point.
        set_client_hooks(object())


def subprocess_with_hard_exit(
    queue: multiprocessing.Queue, host: HostMesh, procs_ref: ProcMesh
) -> None:
    with configured(mesh_orphan_timeout="10s", mesh_bootstrap_enable_pdeathsig=False):
        # The host must survive the client to reap its orphaned procs.
        procs = host.spawn_procs({"gpus": 1})
        actors = procs.spawn("error", ErrorActor)
        actors_on_ref = procs_ref.spawn("error", ErrorActor)
        # Ensure the procs and actors are spawned with a message.
        pids = actors.get_pid.call().get()
        pids = [pid for _, pid in pids]
        pids_on_ref = actors_on_ref.get_pid.call().get()
        pids_on_ref = [pid for _, pid in pids_on_ref]
        # The pids owned by this client will be dead, but the pids on the referenced
        # proc mesh should be alive.
        queue.put(pids)
        queue.put(pids_on_ref)
        # Sleep for a long time so there is time to be interrupted.
        time.sleep(120)


# Supervision polling has no Python config key, so set it before bootstrap.
# A 1s poll permits a 10s orphan timeout and a 3s keepalive warmup: this test
# ran in about 23s, while default 10s polling needed longer waits and about 63s.
@pytest.mark.timeout(120)
@isolate_in_subprocess(env={"HYPERACTOR_MESH_SUPERVISION_POLL_FREQUENCY": "1s"})
def test_client_hard_exit_cleanup() -> None:
    """A surviving host reaps procs owned by a client that exits without cleanup."""
    with configured(mesh_orphan_timeout="10s", mesh_bootstrap_enable_pdeathsig=False):
        host = this_host()
        procs = host.spawn_procs({"gpus": 1})
        survivor = procs.spawn("survivor", ErrorActor)
        survivor.get_pid.call_one().get()
        ctx = multiprocessing.get_context("spawn")
        q = ctx.Queue()
        p = ctx.Process(target=subprocess_with_hard_exit, args=(q, host, procs))
        p.start()
        try:
            pids = q.get(timeout=30)
            pids_on_ref = q.get(timeout=30)
            assert pids and pids_on_ref
            assert all(psutil.Process(pid).ppid() == os.getpid() for pid in pids)

            # Running actors do not prove their controllers sent a keepalive.
            # Allow several 1s polls to arm the host's orphan expiry first.
            time.sleep(3)
            p.terminate()
            p.join(timeout=10)
            assert p.exitcode == -signal.SIGTERM

            deadline = time.monotonic() + 60
            while processes_exist := [pid for pid in pids if is_process_running(pid)]:
                assert time.monotonic() < deadline, (
                    f"orphaned procs still running: {processes_exist}"
                )
                assert all(is_process_running(pid) for pid in pids_on_ref)
                time.sleep(1)

            assert all(is_process_running(pid) for pid in pids_on_ref)
            assert survivor.check.call_one().get() == "this is a healthy check"
        finally:
            if p.is_alive():
                p.kill()
            p.join(timeout=10)
            procs.stop().get()
            q.close()
            q.join_thread()
