# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import threading
from typing import Any

import pytest
from monarch._src.actor.pass_by_reference import registry_size
from monarch.actor import Actor, ActorError, endpoint, this_host, this_proc
from monarch.actor.concurrent import concurrent_endpoint


class SyncActor(Actor):
    @endpoint
    def echo_default(self, x: Any) -> Any:
        return x

    @endpoint(pass_by_reference=True)
    def echo(self, x: Any, *, y: Any = None) -> Any:
        return x

    @endpoint(pass_by_reference=True)
    def mark(self, x: Any, *, y: Any = None) -> None:
        x.append("positional")
        if y is not None:
            y.append("keyword")

    @endpoint(pass_by_reference=True)
    def echo_kw(self, x: Any, *, y: Any = None) -> Any:
        return y

    @endpoint(pass_by_reference=True)
    def echo_lock(self, lock: Any) -> Any:
        lock.acquire()
        lock.release()
        return lock

    @endpoint(pass_by_reference=True)
    def fail(self, x: Any) -> None:
        x.append("failed")
        raise ValueError("boom")

    @endpoint(pass_by_reference=True, explicit_response_port=True)
    def echo_port(self, port: Any, x: Any) -> None:
        port.send(x)


class AsyncActor(Actor):
    @endpoint(pass_by_reference=True)
    async def echo(self, x: Any) -> Any:
        return x

    @concurrent_endpoint(pass_by_reference=True)
    async def echo_concurrent(self, x: Any) -> Any:
        return x


def _ids(value_mesh: Any) -> list[int]:
    return [id(v) for v in value_mesh.values()]


async def test_default_endpoint_copies_arguments_and_results() -> None:
    actor = this_proc().spawn("default", SyncActor)
    obj = [1]
    result = await actor.echo_default.call_one(obj)
    assert result == obj
    assert id(result) != id(obj)


async def test_same_process_preserves_identity_for_args_kwargs_and_results() -> None:
    actor = this_proc().spawn("same", SyncActor)
    obj = [1]
    kw = [2]

    assert id(await actor.echo.call_one(obj)) == id(obj)
    assert id(await actor.echo.choose(obj)) == id(obj)
    assert _ids(await actor.echo.call(obj)) == [id(obj)]
    assert [id(await f) for f in actor.echo.stream(obj)] == [id(obj)]

    assert id(await actor.echo_kw.call_one(obj, y=kw)) == id(kw)

    await actor.mark.call_one(obj, y=kw)
    assert obj == [1, "positional"]
    assert kw == [2, "keyword"]
    assert registry_size() == 0


async def test_async_and_concurrent_endpoints_preserve_identity() -> None:
    actor = this_proc().spawn("async", AsyncActor)
    obj = [1]
    assert id(await actor.echo.call_one(obj)) == id(obj)
    assert id(await actor.echo_concurrent.call_one(obj)) == id(obj)
    assert registry_size() == 0


async def test_explicit_response_port_preserves_identity() -> None:
    actor = this_proc().spawn("port", SyncActor)
    obj = [1]
    assert id(await actor.echo_port.call_one(obj)) == id(obj)
    assert registry_size() == 0


async def test_unpicklable_objects_pass_by_reference() -> None:
    actor = this_proc().spawn("lock", SyncActor)
    lock = threading.Lock()
    result = await actor.echo_lock.call_one(lock)
    assert id(result) == id(lock)
    assert registry_size() == 0


async def test_pending_mesh_immediate_call_passes_by_reference() -> None:
    # Call right after spawn, without waiting for the mesh to be initialized.
    actor = this_proc().spawn("pending", SyncActor)
    obj = [1]
    assert id(await actor.echo.call_one(obj)) == id(obj)
    assert registry_size() == 0


async def test_broadcast_passes_by_reference_and_cleans_up() -> None:
    actor = this_proc().spawn("broadcast", SyncActor)
    obj: list[Any] = []
    actor.mark.broadcast(obj)
    # Round-trip through the same actor so the broadcast has been handled.
    await actor.echo.call_one(None)
    assert obj == ["positional"]
    assert registry_size() == 0


async def test_exception_cleans_up_registry() -> None:
    actor = this_proc().spawn("fail", SyncActor)
    obj: list[Any] = []
    with pytest.raises(ActorError):
        await actor.fail.call_one(obj)
    assert obj == ["failed"]
    assert registry_size() == 0


async def test_cross_process_falls_back_to_pickling() -> None:
    procs = this_host().spawn_procs(per_host={"procs": 2})
    try:
        actors = procs.spawn("remote", SyncActor)
        obj = [1]
        results = await actors.echo.call(obj)
        assert all(v == obj for v in results.values())
        assert all(id(v) != id(obj) for v in results.values())
        assert id(await actors.echo.choose(obj)) != id(obj)

        lock = threading.Lock()
        with pytest.raises(TypeError, match="cannot pickle"):
            await actors.echo_lock.choose(lock)
        assert registry_size() == 0
    finally:
        await procs.stop()
