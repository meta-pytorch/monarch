# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import asyncio
import http.client
import http.server
import json
import os
import pathlib
import shutil
import signal
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import warnings
import weakref
from contextlib import ExitStack, suppress
from types import MappingProxyType, SimpleNamespace
from typing import Any, Callable, cast, Dict, Generator, IO, List, Optional, Set
from unittest.mock import patch

import cloudpickle
import psutil
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor.context import Instance as HyInstance
from monarch._rust_bindings.monarch_hyperactor.handle import _new_handle_pair, Handle
from monarch._rust_bindings.monarch_hyperactor.host_mesh import (
    BootstrapCommand,
    HostMesh as HyHostMesh,
)
from monarch._rust_bindings.monarch_hyperactor.shape import Extent, Point, Shape, Slice
from monarch._rust_bindings.monarch_hyperactor.testing import _handle_observer_count
from monarch._src.actor.actor_mesh import (
    _client_context,
    _context,
    Actor,
    ActorError,
    attach,
    context,
    shutdown_context,
)
from monarch._src.actor.bootstrap import attach_to_workers
from monarch._src.actor.endpoint import endpoint
from monarch._src.actor.future import _ready_handle, Future
from monarch._src.actor.host_mesh import (
    _spawn_admin,
    default_bootstrap_cmd,
    HostMesh,
    this_host,
    this_proc,
)
from monarch._src.actor.pickle import flatten, unflatten
from monarch._src.actor.proc_mesh import _get_bootstrap_args, get_or_spawn_controller
from monarch._src.actor.rendezvous import connect, RendezvousAddr
from monarch._src.job import host_metrics_actor
from monarch._src.job.job import ProcessState
from monarch._src.job.process import ProcessJob
from monarch._src.job.service_identity import new_service_proc_id, service_proc_addr
from monarch._src.job.telemetry_actor import TelemetryActor
from monarch.actor import MeshFailure
from monarch.config import configured
from monarch.distributed_telemetry.engine import QueryEngine
from rdma_test_utils import requires_native_rdma
from scoped_state import scoped_state


@pytest.mark.timeout(60)
def test_process_job_host_mesh() -> None:
    with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
        host = state.hosts
        assert host.extent.labels == ["hosts"]
        assert host.extent.sizes == [1]
        assert not host.stream_logs
        hy_host = host._hy_host_mesh.get()
        assert hy_host.region.labels == host.region.labels
        assert hy_host.region.slice() == host.region.slice()


@pytest.mark.timeout(60)
def test_multi_host_mesh() -> None:
    with scoped_state(ProcessJob({"hosts": 8}), cached_path=None) as state:
        host = state.hosts
        assert host.extent.labels == ["hosts"]
        assert host.extent.sizes == [8]
        assert not host.stream_logs
        assert host._ndslice == Slice(offset=0, sizes=[8], strides=[1])
        assert host._labels == ("hosts",)
        hy_host = host._hy_host_mesh.get()
        assert hy_host.region.labels == host.region.labels
        assert hy_host.region.slice() == host.region.slice()

        # Hosts 5 and 7
        slice_shape = Shape(
            labels=["hosts"], slice=Slice(offset=5, sizes=[2], strides=[2])
        )
        sliced = host._new_with_shape(slice_shape)
        assert sliced.extent.labels == ["hosts"]
        assert sliced.extent.sizes == [2]
        assert not sliced.stream_logs
        assert sliced._ndslice == Slice(offset=5, sizes=[2], strides=[2])
        assert sliced._labels == ("hosts",)
        hy_sliced = sliced._hy_host_mesh.get()
        assert hy_sliced.region.labels == sliced.region.labels
        assert hy_sliced.region.slice() == sliced.region.slice()

        # Keep the native mesh unresolved so slicing must take the pending path.
        host._inner_host_mesh, complete_host_mesh = _new_handle_pair()
        try:
            assert host._hy_host_mesh.poll() is None
            pending_sliced = host._new_with_shape(slice_shape)
            assert pending_sliced._hy_host_mesh.poll() is None
        finally:
            complete_host_mesh.set_result(hy_host)

        hy_pending_sliced = pending_sliced._hy_host_mesh.get()
        assert hy_pending_sliced.region.labels == pending_sliced.region.labels
        assert hy_pending_sliced.region.slice() == pending_sliced.region.slice()


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_spawn_proc_mesh() -> None:
    with scoped_state(ProcessJob({"hosts": 8}), cached_path=None) as state:
        host = state.hosts
        proc_mesh = host.spawn_procs(name="proc")
        assert proc_mesh._host_mesh is host
        assert proc_mesh._ndslice == host._ndslice
        assert tuple(proc_mesh._labels) == host._labels
        hy_proc_mesh = proc_mesh._proc_mesh.get()
        assert tuple(hy_proc_mesh.region.labels) == host._labels
        assert hy_proc_mesh.region.slice() == host.region.slice()

        # Hosts 5 and 7
        sliced_host = host._new_with_shape(
            Shape(labels=["hosts"], slice=Slice(offset=5, sizes=[2], strides=[2]))
        )
        sliced_proc = sliced_host.spawn_procs(
            name="proc_sliced", per_host={"gpus": 3, "just_for_fun": 4}
        )
        hy_sliced_proc = sliced_proc._proc_mesh.get()
        assert sliced_proc._host_mesh is sliced_host
        assert sliced_proc._ndslice == Slice(
            offset=0, sizes=[2, 3, 4], strides=[12, 4, 1]
        )
        assert sliced_proc._labels == ["hosts", "gpus", "just_for_fun"]
        assert hy_sliced_proc.region.labels == sliced_proc._labels
        assert hy_sliced_proc.region.slice() == sliced_proc._ndslice


@pytest.mark.timeout(60)
def test_pickle() -> None:
    with scoped_state(ProcessJob({"hosts": 8}), cached_path=None) as state:
        host = state.hosts
        host.initialized.get()
        _unused, pickled = flatten(host, lambda _: False)
        unpickled = unflatten(pickled.freeze(), _unused)
        assert isinstance(unpickled, HostMesh)
        assert host.extent.labels == ["hosts"]
        assert host.extent.sizes == [8]
        assert not host.stream_logs
        assert host._ndslice == Slice(offset=0, sizes=[8], strides=[1])
        assert host._labels == ("hosts",)
        hy_host = host._hy_host_mesh.get()
        assert hy_host.region.labels == host.region.labels
        assert hy_host.region.slice() == host.region.slice()


class RankActor(Actor):
    @endpoint
    async def get_rank(self) -> int:
        return context().actor_instance.rank.rank

    @endpoint
    async def get_pid(self) -> int:
        return os.getpid()


class HostFailureOwner(Actor):
    def __init__(self, host: HostMesh) -> None:
        self.worker = host.spawn_procs().spawn("worker", RankActor)
        self.failures: list[str] = []

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.failures.append(failure.mesh_name)
        return True

    @endpoint
    async def worker_pid(self) -> int:
        return await self.worker.get_pid.call_one()

    @endpoint
    async def failures_seen(self) -> list[str]:
        return self.failures


@pytest.mark.skipif(sys.platform != "linux", reason="uses Linux process sessions")
@pytest.mark.timeout(60)
@pytest.mark.parametrize("mode", ["proc", "host", "shutdown"])
@isolate_in_subprocess(env={"HYPERACTOR_MESH_SUPERVISION_POLL_FREQUENCY": "100ms"})
def test_host_loss_reaches_owner(mode: str) -> None:
    """Process and host crashes notify an idle mesh's owner; shutdown does not."""
    with configured(
        get_proc_state_max_idle="1s",
        get_actor_state_max_idle="1s",
        data_supervision_timeout="2s",
        actor_monitor_request_timeout="1s",
    ):
        job = ProcessJob({"hosts": 1})
        try:
            host = job.state(cached_path=None).hosts
            owner = this_host().spawn_procs().spawn("owner", HostFailureOwner, host)
            worker_pid = owner.worker_pid.call_one().get(timeout=30)
            if mode == "proc":
                os.kill(worker_pid, signal.SIGKILL)
            elif mode == "host":
                session = os.getsid(job._host_to_pid["hosts_0"].pid)
                for pid in filter(str.isdigit, os.listdir("/proc")):
                    with suppress(OSError):
                        if os.getsid(int(pid)) == session:
                            os.kill(int(pid), signal.SIGKILL)
            else:
                host.shutdown().get(timeout=30)

            deadline = time.monotonic() + (3 if mode == "shutdown" else 15)
            while time.monotonic() < deadline:
                failures = owner.failures_seen.call_one().get(timeout=5)
                if any(name.startswith("worker-") for name in failures):
                    break
                time.sleep(0.1)
            # pyrefly: ignore [unbound-name]
            assert any(name.startswith("worker-") for name in failures) == (
                mode != "shutdown"
            ), failures
            if mode == "host":
                with pytest.raises(
                    ActorError,
                    match=(
                        "unreachable|supervision liveness failed"
                        "|timeout waiting for message from proc mesh agent|timed out"
                    ),
                ):
                    owner.worker_pid.call_one().get(timeout=7)
        finally:
            job.kill()


def is_process_running(pid: int) -> bool:
    """Check if a process with the given PID is still running.

    An unreaped (zombie) process has exited even though its PID still exists.
    A killed worker's orphaned children are reparented to PID 1, and a
    container's PID 1 may never reap them, as on OSDC runners.
    """
    try:
        os.kill(pid, 0)  # Signal 0 doesn't kill, just checks if process exists
    except OSError:
        return False
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except (psutil.ZombieProcess, psutil.NoSuchProcess):
        return False
    except psutil.AccessDenied:
        return True


def _wait_for_marker(path: pathlib.Path) -> None:
    # Stress runs start several isolated ProcessJobs at once, so reaching the
    # bootstrap wrapper can take longer than a focused run.
    deadline = time.monotonic() + 30
    while not path.exists():
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for marker {path}")
        time.sleep(0.01)


async def _wait_for_event(event: threading.Event, message: str) -> None:
    reached = await asyncio.wait_for(
        asyncio.to_thread(event.wait, 30),
        timeout=35,
    )
    assert reached, message


class _AwaitRecord:
    """Record when a synthetic pending spawn is actually awaited."""

    def __init__(self, record: list[str], value: str) -> None:
        self._record = record
        self._value = value

    def __await__(self) -> Generator[Any, None, None]:
        async def record() -> None:
            self._record.append(self._value)

        return record().__await__()


class _PendingActorRecord:
    """Record native creation and explicit stop requests during host teardown."""

    def __init__(self, record: list[str]) -> None:
        self._record = record

    @property
    def _created(self) -> Future[None]:
        self._record.append("pending_actor")
        return Future._from_handle(_ready_handle(None))

    @property
    def initialized(self) -> Future[None]:
        raise AssertionError("shutdown must not wait for actor readiness")

    def stop(self) -> Future[None]:
        self._record.append("pending_actor_stop")
        return Future._from_handle(_ready_handle(None))


class _HostTeardownCallThrough:
    """Observe binding calls while forwarding every call to the real mesh.

    The wrapper can count entry into ``PyHostMesh.stop`` and ``shutdown``. It
    cannot see which ``SharedCell::take`` branch Rust takes, so tests must not
    use it to claim that an inner domain operation ran.
    """

    def __init__(
        self,
        inner: HyHostMesh,
        record: list[str] | None = None,
        release: threading.Event | None = None,
    ) -> None:
        self._inner = inner
        self._record = record
        self._release = release
        self.entered = threading.Event()
        self.calls: list[str] = []

    def _call(self, operation: str, call: Callable[[], Handle[None]]) -> Handle[None]:
        self.calls.append(operation)
        if self._record is not None:
            self._record.append(f"native_{operation}")
        self.entered.set()
        release = self._release
        if release is None:
            return call()
        release_event = cast(threading.Event, release)
        handle, completer = _new_handle_pair()

        # The binding starts its operation when called, so call it only after
        # the release.
        def gated() -> None:
            if not release_event.wait(timeout=30):
                completer.set_exception(
                    TimeoutError("host teardown release was not published")
                )
                return
            try:
                call().get()
            except Exception as error:
                completer.set_exception(error)
            else:
                completer.set_result(None)

        threading.Thread(target=gated, daemon=True).start()
        return handle

    def shutdown(self, instance: HyInstance) -> Handle[None]:
        return self._call("shutdown", lambda: self._inner.shutdown(instance))

    def stop(self, instance: HyInstance) -> Handle[None]:
        return self._call("stop", lambda: self._inner.stop(instance))


def _install_host_teardown_call_through(
    host: HostMesh,
    record: list[str] | None = None,
    release: threading.Event | None = None,
    inner: HyHostMesh | None = None,
) -> _HostTeardownCallThrough:
    if inner is None:
        inner = host._hy_host_mesh.get()
    call_through = _HostTeardownCallThrough(inner, record, release)
    # HostMesh reads this value through the Handle interface. The test wrapper
    # preserves that interface and forwards every teardown call to the exact
    # native object it replaced.
    host._inner_host_mesh = _ready_handle(cast(HyHostMesh, call_through))
    return call_through


def _gated_bootstrap_command(
    directory: pathlib.Path,
) -> tuple[BootstrapCommand, pathlib.Path, pathlib.Path]:
    entered = directory / "bootstrap-entered"
    release = directory / "bootstrap-release"
    wrapper = directory / "gated-bootstrap.py"
    wrapper.write_text(
        textwrap.dedent(
            """\
            import os
            import pathlib
            import sys
            import time

            entered, release, program, arg0, *args = sys.argv[1:]
            pathlib.Path(entered).touch()
            deadline = time.monotonic() + 30
            while not pathlib.Path(release).exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("bootstrap release marker was not published")
                time.sleep(0.01)
            os.execvpe(program, [arg0, *args], os.environ)
            """
        )
    )

    base = default_bootstrap_cmd()
    # BootstrapCommand's Rust binding exposes every field, but its stub declares
    # only env. Read the argv from the helper used by default_bootstrap_cmd so
    # this fixture follows the real default without widening the production stub.
    original_program, original_args, _ = _get_bootstrap_args()
    command = BootstrapCommand(
        sys.executable,
        None,
        [
            str(wrapper),
            str(entered),
            str(release),
            original_program,
            original_program,
            *(original_args or []),
        ],
        dict(base.env),
    )
    return command, entered, release


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_preconstructed_shutdowns_drain_after_observer_cancellation() -> None:
    job = ProcessJob({"hosts": 1})
    release = threading.Event()
    first_shutdown: Future[None] | None = None
    try:
        host = job.state(cached_path=None).hosts
        proc_mesh = host.spawn_procs(name="drain_order")
        await asyncio.wait_for(proc_mesh.initialized, timeout=30)
        inner = host._hy_host_mesh.poll()
        assert inner is not None

        order: list[str] = []
        # These synthetic completions sit in the real pending-proc and
        # pending-actor queues. They prove traversal and ordering through those
        # queues, not the lifecycle of real proc or actor spawns.
        host._pending_spawns = [cast(Any, _AwaitRecord(order, "pending_proc"))]
        proc_mesh._pending_actor_spawns = [cast(Any, _PendingActorRecord(order))]
        flush_logging = proc_mesh._logging_manager.flush_async

        async def record_logging_flush() -> None:
            await flush_logging()
            order.append("logging_flush")

        call_through = _install_host_teardown_call_through(
            host,
            order,
            release,
            inner,
        )
        first_shutdown = host.shutdown()
        second_shutdown = host.shutdown()
        assert order == []
        assert call_through.calls == []

        with patch.object(
            proc_mesh._logging_manager,
            "flush_async",
            record_logging_flush,
        ):
            observer = first_shutdown.as_asyncio()
            await _wait_for_event(
                call_through.entered,
                "host shutdown did not reach the native binding",
            )
            assert order == [
                "pending_proc",
                "pending_actor",
                "logging_flush",
                "native_shutdown",
            ]
            assert call_through.calls == ["shutdown"]

            assert observer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await observer

            release.set()
            assert (
                await asyncio.wait_for(
                    asyncio.to_thread(first_shutdown.get, 30),
                    timeout=35,
                )
                is None
            )
            assert await asyncio.wait_for(first_shutdown, timeout=30) is None
            assert host._inner_host_mesh is None

            with pytest.raises(RuntimeError) as second_error:
                await asyncio.wait_for(second_shutdown, timeout=30)
            assert type(second_error.value) is RuntimeError
            assert str(second_error.value) == "HostMesh has already been shut down"
            assert order == [
                "pending_proc",
                "pending_actor",
                "logging_flush",
                "native_shutdown",
                "logging_flush",
            ]
            assert call_through.calls == ["shutdown"]
    finally:
        release.set()
        try:
            if first_shutdown is not None:
                try:
                    await asyncio.wait_for(first_shutdown, timeout=30)
                except (Exception, asyncio.CancelledError):
                    pass
        finally:
            job.kill()


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_shutdown_host_mesh() -> None:
    with scoped_state(ProcessJob({"hosts": 2}), cached_path=None) as state:
        hm = state.hosts
        discarded_stop = hm.stop()
        discarded_shutdown = hm.shutdown()
        del discarded_stop, discarded_shutdown
        pm = hm.spawn_procs(per_host={"gpus": 2})
        am = pm.spawn("actor", RankActor)
        am.get_rank.choose().get(timeout=30)
        assert hm.shutdown().get(timeout=30) is None
        assert hm._inner_host_mesh is None


@pytest.mark.timeout(120)
@pytest.mark.parametrize("method", ["stop", "shutdown"])
@pytest.mark.parametrize("observer", ["get", "await", "get_in_loop"])
@isolate_in_subprocess
def test_host_teardown_completes_for_each_observer_kind(
    method: str, observer: str
) -> None:
    with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
        hm = state.hosts
        assert hm.spawn_procs(per_host={"gpus": 1}).initialized.get(timeout=30)

        async def observe_in_loop() -> object:
            teardown = getattr(hm, method)()
            if observer == "await":
                return await teardown
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                return teardown.get(timeout=30)

        if observer == "get":
            assert getattr(hm, method)().get(timeout=30) is None
        else:
            assert asyncio.run(observe_in_loop()) is None
        if method == "shutdown":
            assert hm._inner_host_mesh is None


@pytest.mark.timeout(60)
async def test_drain_waits_for_a_spawn_appended_during_an_overlapping_drain() -> None:
    order: list[str] = []
    release = asyncio.Event()
    late = _AwaitRecord(order, "late")

    class _GatedSpawn:
        selected = 0

        def __await__(self) -> Generator[Any, None, None]:
            self.selected += 1

            async def wait() -> None:
                await release.wait()
                order.append("first")

            return wait().__await__()

    async def noop() -> None:
        pass

    first = _GatedSpawn()
    host = SimpleNamespace(_pending_spawns=[first], _proc_meshes=[])

    # The first drain to finish its pending-spawn loop appends the late spawn
    # while the other drain is still waiting for `first`.
    appended = False

    async def append_late() -> None:
        nonlocal appended
        if not appended:
            appended = True
            host._pending_spawns.append(late)
        await asyncio.sleep(0)

    proc_mesh = SimpleNamespace(
        _drain_pending_actor_spawns=append_late,
        _logging_manager=SimpleNamespace(flush_async=noop),
    )
    host._proc_meshes.append(proc_mesh)
    drains = [
        asyncio.ensure_future(HostMesh._drain_pending_spawns(cast(HostMesh, host)))
        for _ in range(2)
    ]

    async def both_drains_selected_first() -> None:
        while first.selected < 2:
            await asyncio.sleep(0)

    try:
        await asyncio.wait_for(both_drains_selected_first(), timeout=10)
        release.set()
        await asyncio.wait_for(asyncio.gather(*drains), timeout=10)
    finally:
        release.set()
        for drain in drains:
            drain.cancel()
        await asyncio.wait_for(
            asyncio.gather(*drains, return_exceptions=True), timeout=10
        )
    assert order == ["first", "first", "late"]
    assert host._pending_spawns == []


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_shutdown_immediately_after_proc_spawn_without_actor() -> None:
    with ExitStack() as cleanup:
        job = ProcessJob({"hosts": 1})
        cleanup.callback(job.kill)
        hm = job.state(cached_path=None).hosts
        hm.spawn_procs(name="pending_proc")

        shutdown_result = hm.shutdown().get(timeout=10.0)
        cleanup.pop_all()
        assert shutdown_result is None

        assert hm._inner_host_mesh is None
        with pytest.raises(
            RuntimeError,
            match="HostMesh has already been shut down",
        ):
            hm.spawn_procs()


@pytest.mark.timeout(90)
@isolate_in_subprocess
def test_shutdown_waits_for_a_pending_proc_spawn_after_caller_drops_mesh() -> None:
    with tempfile.TemporaryDirectory(prefix="monarch_spawn_gate_") as directory:
        command, entered, release = _gated_bootstrap_command(pathlib.Path(directory))
        with ExitStack() as cleanup:
            job = ProcessJob({"hosts": 1})
            cleanup.callback(job.kill)
            cleanup.callback(release.touch)
            hm = job.state(cached_path=None).hosts
            proc_mesh = hm.spawn_procs(
                name="pending_proc",
                bootstrap_command=command,
            )
            # HostMesh retains the raw native spawn in _pending_spawns and the
            # ProcMesh retains a second Handle that waits for logging and setup.
            # Keep witnesses for both before discarding the caller's ProcMesh.
            spawn = hm._pending_spawns[-1]
            proc_initialization = proc_mesh._proc_mesh
            retained_proc_mesh = weakref.ref(proc_mesh)
            del proc_mesh
            assert retained_proc_mesh() is hm._proc_meshes[-1]
            _wait_for_marker(entered)

            flush_entered = threading.Event()
            flush_exited = threading.Event()
            release_shutdown = threading.Event()
            cleanup.callback(release_shutdown.set)
            flush_pending_spawns = hm._drain_pending_spawns

            async def record_flush_entry() -> None:
                flush_entered.set()
                await flush_pending_spawns()
                flush_exited.set()
                released = await asyncio.to_thread(release_shutdown.wait, 30)
                if not released:
                    raise TimeoutError("native shutdown release was not published")

            with patch.object(hm, "_drain_pending_spawns", record_flush_entry):
                shutdown = hm.shutdown()
                shutdown_results: list[None] = []
                shutdown_errors: list[Exception] = []
                shutdown_done = threading.Event()

                def drive_shutdown() -> None:
                    try:
                        shutdown_results.append(shutdown.get(timeout=45))
                    except Exception as error:
                        shutdown_errors.append(error)
                    finally:
                        shutdown_done.set()

                shutdown_thread = threading.Thread(
                    target=drive_shutdown,
                    daemon=True,
                    name="drive-host-mesh-shutdown",
                )
                shutdown_thread.start()
                try:
                    # Start shutdown on another thread so entry into the flush,
                    # rather than thread scheduling, is the synchronization
                    # point for proving that the pending spawn blocks it.
                    assert flush_entered.wait(timeout=10)
                    assert spawn.poll() is None
                    assert proc_initialization.poll() is None
                    assert not flush_exited.is_set()
                    assert not shutdown_done.is_set()

                    release.touch()
                    completion_deadline = time.monotonic() + 30
                    while spawn.poll() is None:
                        if time.monotonic() >= completion_deadline:
                            raise AssertionError(
                                "proc spawn did not complete after bootstrap release"
                            )
                        time.sleep(0.01)
                    assert flush_exited.wait(
                        timeout=max(0.0, completion_deadline - time.monotonic())
                    )
                    proc_initialization_value = proc_initialization.poll()
                    while proc_initialization_value is None:
                        if time.monotonic() >= completion_deadline:
                            raise AssertionError(
                                "proc initialization did not complete after bootstrap release"
                            )
                        time.sleep(0.01)
                        proc_initialization_value = proc_initialization.poll()
                    release_shutdown.set()
                    assert shutdown_done.wait(timeout=15)
                finally:
                    release.touch()
                    release_shutdown.set()
                    try:
                        if shutdown_thread.is_alive():
                            job.kill()
                    finally:
                        shutdown_thread.join(timeout=10)

                assert not shutdown_thread.is_alive()
                assert flush_exited.is_set()
                assert shutdown_errors == []
                assert shutdown_results == [None]

            assert spawn.poll() is not None
            assert proc_initialization_value is not None
            assert hm._pending_spawns == []
            assert hm._inner_host_mesh is None
            with pytest.raises(
                RuntimeError,
                match="HostMesh has already been shut down",
            ):
                hm.spawn_procs()


def _spawn_embedded_worker(addr: str, child_output: IO[str]) -> "subprocess.Popen[str]":
    env = {**os.environ}
    if "FB_XAR_INVOKED_NAME" in os.environ:
        env["PYTHONPATH"] = ":".join(sys.path)
    return subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from monarch.actor import run_worker_loop_until_shutdown; "
            f"run_worker_loop_until_shutdown(address={addr!r}, "
            'ca="trust_all_connections"); print("RETURNED", flush=True)',
        ],
        env=env,
        stdout=child_output,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )


def _reap_embedded_worker(child: "subprocess.Popen[str]", *, body_failed: bool) -> None:
    """Tear the worker down without masking a failure from the test body.

    Only raises on an otherwise-clean run; `body_failed` is passed in rather
    than inferred from `sys.exc_info()`, which reports the currently *handled*
    exception and can belong to an enclosing frame.
    """
    cleanup_failures: List[Exception] = []
    try:
        shutdown_context().get()
    except Exception as e:
        cleanup_failures.append(e)
    if child.poll() is None:
        with suppress(ProcessLookupError):
            os.killpg(child.pid, signal.SIGKILL)
        try:
            child.wait(timeout=10.0)
        except subprocess.TimeoutExpired as e:
            cleanup_failures.append(e)
    if cleanup_failures and not body_failed:
        raise ExceptionGroup("embedded worker cleanup failed", cleanup_failures)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_embedded_worker_loop_returns_after_host_shutdown() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    addr = f"tcp://127.0.0.1:{port}"
    with tempfile.TemporaryFile(mode="w+t") as child_output:
        child = _spawn_embedded_worker(addr, child_output)

        def read_child_output() -> str:
            child_output.seek(0)
            return child_output.read()

        body_failed = False
        try:
            hosts = attach_to_workers(ca="trust_all_connections", workers=[addr])
            hosts.initialized.get()
            hosts.shutdown().get()
            child.wait(timeout=20)
        except BaseException as e:
            body_failed = True
            e.add_note(f"embedded worker output:\n{read_child_output()}")
            raise
        finally:
            _reap_embedded_worker(child, body_failed=body_failed)

        output = read_child_output()
        assert child.returncode == 0, f"embedded worker failed:\n{output}"
        assert "RETURNED" in output


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_alias_bootstrap() -> None:
    """A worker started with an alias address (dial_to@bind_to) is reachable.

    The alias format `tcp://PUBLIC:PORT@tcp://0.0.0.0:PORT` lets a worker
    advertise a dialable address while binding to a wildcard interface. This
    is required where binding directly to the advertised address is not
    possible (e.g. behind NAT, where only `0.0.0.0` can be bound).
    """
    procs = []
    workers = []
    for _i in range(2):
        # Reserve an ephemeral port, then release it so the worker can bind
        # to it via the alias's bind_to address.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        env = {**os.environ}
        if "FB_XAR_INVOKED_NAME" in os.environ:
            env["PYTHONPATH"] = ":".join(sys.path)

        # dial_to advertises a reachable address; bind_to listens on the
        # wildcard interface.
        addr = f"tcp://127.0.0.1:{port}@tcp://0.0.0.0:{port}"
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys; from monarch.actor import run_worker_loop_forever; "
                f'run_worker_loop_forever(address={addr!r}, ca="trust_all_connections")',
            ],
            env=env,
        )
        procs.append(proc)
        # Pass the full alias through attach_to_workers. The attach path must
        # canonicalize this to dial_to before discovering the host identity.
        workers.append(addr)

    try:
        # pyrefly: ignore [bad-argument-type]
        hosts = attach_to_workers(ca="trust_all_connections", workers=workers)
        am = hosts.spawn_procs(per_host={"gpus": 1}).spawn("rank", RankActor)
        ranks = sorted(v for _, v in am.get_rank.call().get().items())
        assert ranks == [0, 1]
        hosts.shutdown().get()
    finally:
        for proc in procs:
            proc.kill()
            proc.wait()


def _start_bare_address_worker(addr: str) -> subprocess.Popen[bytes]:
    env = {**os.environ}
    if "FB_XAR_INVOKED_NAME" in os.environ:
        env["PYTHONPATH"] = ":".join(sys.path)
    return subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from monarch.actor import run_worker_loop_forever; "
            f'run_worker_loop_forever(address={addr!r}, ca="trust_all_connections")',
        ],
        env=env,
        start_new_session=True,
        stdin=subprocess.DEVNULL,
    )


def _stop_bare_address_worker(
    worker: subprocess.Popen[bytes], actor_pids: list[int]
) -> None:
    # Native proc launchers put each child in its own process group. Own all
    # groups created by this test, including children orphaned by a host crash.
    for pid in [worker.pid, *actor_pids]:
        with suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)
    worker.wait(timeout=10)
    actor_pids.clear()


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_attach_to_workers_discovers_bare_address_identity() -> None:
    """Make two attachments from one caller, then discover a replacement at
    the same frontend. Observe stale-reference transport failure explicitly."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    addr = f"tcp://127.0.0.1:{port}"

    import monarch.actor

    faults: list[str] = []
    faulted = threading.Event()

    def capture_stale_delivery(failure: Any) -> None:
        faults.append(failure.report())
        faulted.set()

    original_hook = monarch.actor.unhandled_fault_hook
    worker = _start_bare_address_worker(addr)
    actor_pids: list[int] = []
    try:
        first = attach_to_workers(ca="trust_all_connections", workers=[addr], name="a")
        second = attach_to_workers(ca="trust_all_connections", workers=[addr], name="b")
        old_actor = first.spawn_procs(per_host={"gpus": 1}, name="first").spawn(
            "rank", RankActor
        )
        other_actor = second.spawn_procs(per_host={"gpus": 1}, name="second").spawn(
            "rank", RankActor
        )
        for actor in [old_actor, other_actor]:
            assert list(actor.get_rank.call().get(timeout=30).values()) == [0]
            actor_pids.extend(actor.get_pid.call().get(timeout=30).values())

        # Transport failures reach the root supervision hook, whose default
        # exits via KeyboardInterrupt. Observe the explicit delivery failure
        # while keeping this caller alive to reach the replacement.
        monarch.actor.unhandled_fault_hook = capture_stale_delivery
        _stop_bare_address_worker(worker, actor_pids)
        worker = _start_bare_address_worker(addr)
        restarted = attach_to_workers(
            ca="trust_all_connections", workers=[addr], name="restarted"
        )
        replacement = restarted.spawn_procs(per_host={"gpus": 1}, name="first").spawn(
            "rank", RankActor
        )
        assert list(replacement.get_rank.call().get(timeout=30).values()) == [0]
        actor_pids.extend(replacement.get_pid.call().get(timeout=30).values())
        faulted.clear()
        first_new_fault = len(faults)
        # A transport failure is delivered through root supervision, rather
        # than an ActorError reply. Avoid creating a reply future that cannot
        # be satisfied by the dead incarnation.
        old_actor.get_rank.broadcast()
        assert faulted.wait(timeout=15), "stale transport delivery did not fail"
        assert any(
            "undeliverable" in report and addr in report
            for report in faults[first_new_fault:]
        ), faults
        assert list(replacement.get_rank.call().get(timeout=30).values()) == [0]
        restarted.shutdown().get(timeout=30)
    finally:
        _stop_bare_address_worker(worker, actor_pids)
        monarch.actor.unhandled_fault_hook = original_hook


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_an_ordinary_connection_cannot_obtain_a_host_agent() -> None:
    """A worker's agent pairs only through attach's own protocol, so an
    ordinary `connect` to its address is refused and gets no host-management
    authority."""
    with tempfile.TemporaryDirectory() as directory:
        worker_addr = service_proc_addr(
            f"ipc://{directory}/worker", new_service_proc_id()
        )
        worker = _start_bare_address_worker(worker_addr)
        try:
            # The worker answers attach, so its agent is offered.
            hosts = attach_to_workers(ca="trust_all_connections", workers=[worker_addr])
            hosts.initialized.get(timeout=60)

            agent = RendezvousAddr.from_str(f"host_agent.{worker_addr}")
            connected = connect(
                agent,
                Actor,
                actor=context().actor_instance,
                region=Extent([], []).region,
            )
            with pytest.raises(ValueError, match="protocol mismatch"):
                connected.initialized.get(timeout=60)
            hosts.shutdown().get(timeout=60)
        finally:
            _stop_bare_address_worker(worker, [])


def _deny_new_connects_for_relay_client() -> None:
    """Deny connect(2) on every native thread in this isolated test process.

    Existing duplex connections remain usable. Install the BPF program directly
    so Buck's pinned libc does not need to load the host's libseccomp.
    """
    import ctypes
    import errno
    import platform

    syscalls = {
        "x86_64": (317, 42, 0xC000003E),
        "aarch64": (277, 203, 0xC00000B7),
    }
    machine = platform.machine()
    if machine not in syscalls:
        pytest.skip(f"network-boundary filter does not support {machine}")
    seccomp_nr, connect_nr, arch = syscalls[machine]

    class SockFilter(ctypes.Structure):
        _fields_ = [
            ("code", ctypes.c_ushort),
            ("jt", ctypes.c_ubyte),
            ("jf", ctypes.c_ubyte),
            ("k", ctypes.c_uint),
        ]

    class SockFprog(ctypes.Structure):
        _fields_ = [("len", ctypes.c_ushort), ("filter", ctypes.POINTER(SockFilter))]

    instructions = (SockFilter * 7)(
        SockFilter(0x20, 0, 0, 4),  # load seccomp_data.arch
        SockFilter(0x15, 1, 0, arch),
        SockFilter(0x06, 0, 0, 0x80000000),  # kill on an unexpected ABI
        SockFilter(0x20, 0, 0, 0),  # load seccomp_data.nr
        SockFilter(0x15, 0, 1, connect_nr),
        SockFilter(0x06, 0, 0, 0x50000 | errno.EACCES),
        SockFilter(0x06, 0, 0, 0x7FFF0000),  # allow all other syscalls
    )
    program = SockFprog(len(instructions), instructions)
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    assert libc.prctl(38, 1, 0, 0, 0) == 0, ctypes.get_errno()  # NO_NEW_PRIVS
    # SET_MODE_FILTER with TSYNC also confines Tokio's existing worker threads.
    assert libc.syscall(seccomp_nr, 1, 1, ctypes.byref(program)) == 0, (
        ctypes.get_errno()
    )


@pytest.mark.skipif(sys.platform != "linux", reason="requires Linux seccomp TSYNC")
@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_worker_rediscovery_through_gateway_without_client_dials() -> None:
    """C can use its established attachment to A; only A may dial B.

    Restart B with the same address and Pod UID environment. Neither worker
    identities nor updated launcher metadata are supplied to C at any point.
    """
    import errno

    import monarch.actor

    ports = []
    for _ in range(2):
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            ports.append(reserved.getsockname()[1])
    relay_address, worker_address = [f"tcp://127.0.0.1:{port}" for port in ports]
    worker_location = worker_address
    # This pre-filter supervisor owns worker restarts, so B2 does not inherit
    # C's connection-denying filter. All launches use the exact same bare URL.
    supervisor_script = textwrap.dedent("""\
        import os, signal, subprocess, sys
        from contextlib import suppress
        import psutil
        addresses = sys.argv[1:]
        workers = {}
        def launch(index):
            env = {
                **os.environ,
                "PYTHONPATH": os.pathsep.join(sys.path),
                "MONARCH_POD_UID": "same-pod-b" if index else "pod-a",
            }
            workers[index] = subprocess.Popen([
                sys.executable, "-c",
                "from monarch.actor import run_worker_loop_forever; "
                f"run_worker_loop_forever(address={addresses[index]!r}, ca='trust_all_connections')",
            ], env=env, start_new_session=True, stdout=sys.stderr)
        def stop(index):
            worker = workers.pop(index, None)
            if worker is None:
                return
            with suppress(psutil.NoSuchProcess):
                for child in reversed(psutil.Process(worker.pid).children(recursive=True)):
                    with suppress(ProcessLookupError):
                        os.killpg(child.pid, signal.SIGKILL)
            with suppress(ProcessLookupError):
                os.killpg(worker.pid, signal.SIGKILL)
            worker.wait(timeout=10)
        try:
            launch(0)
            launch(1)
            print("started", flush=True)
            for command in sys.stdin:
                if command.strip() == "restart":
                    stop(1)
                    launch(1)
                    print("restarted", flush=True)
                else:
                    break
        finally:
            for index in list(workers):
                stop(index)
        """)
    # Pass this interpreter's import path explicitly; Buck-built test
    # interpreters do not expose it to child interpreters through PYTHONPATH.
    supervisor = subprocess.Popen(
        [sys.executable, "-u", "-c", supervisor_script, relay_address, worker_address],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    faults: list[str] = []
    faulted = threading.Event()
    original_hook = monarch.actor.unhandled_fault_hook

    def capture_stale(failure: Any) -> None:
        faults.append(failure.report())
        faulted.set()

    try:
        assert supervisor.stdout is not None
        assert supervisor.stdin is not None
        assert supervisor.stdout.readline().strip() == "started"
        attach(relay_address)
        # Bootstrap all caller context before denying every future connect(2).
        context()
        _deny_new_connects_for_relay_client()
        with socket.socket() as blocked:
            with pytest.raises(OSError) as failure:
                blocked.connect(("127.0.0.1", ports[1]))
            assert failure.value.errno == errno.EACCES
        # A and C have their own service procs. B's environment proves the
        # response came from B rather than either ambient same-label proc.
        first = attach_to_workers(
            ca="trust_all_connections", workers=[worker_location], name="relay-b1"
        )
        old_actor = first.spawn_procs(per_host={"gpus": 1}).spawn("echo", EchoActor)
        assert list(
            old_actor.getenv.call("MONARCH_POD_UID").get(timeout=30).values()
        ) == ["same-pod-b"]
        assert list(old_actor.echo.call("before").get(timeout=30).values()) == [
            "before"
        ]
        monarch.actor.unhandled_fault_hook = capture_stale
        supervisor.stdin.write("restart\n")
        supervisor.stdin.flush()
        assert supervisor.stdout.readline().strip() == "restarted"
        second = attach_to_workers(
            ca="trust_all_connections", workers=[worker_location], name="relay-b2"
        )
        replacement = second.spawn_procs(per_host={"gpus": 1}).spawn("echo", EchoActor)
        assert list(
            replacement.getenv.call("MONARCH_POD_UID").get(timeout=30).values()
        ) == ["same-pod-b"]
        assert list(replacement.echo.call("after").get(timeout=30).values()) == [
            "after"
        ]
        faulted.clear()
        old_actor.echo.broadcast("stale")
        assert faulted.wait(15), "old incarnation must fail rather than rebind"
        assert any("undeliverable" in failure for failure in faults), faults
        assert list(replacement.echo.call("still live").get(timeout=30).values()) == [
            "still live"
        ]
        second.shutdown().get(timeout=30)
    finally:
        monarch.actor.unhandled_fault_hook = original_hook
        if supervisor.stdin is not None:
            with suppress(BrokenPipeError):
                supervisor.stdin.write("stop\n")
                supervisor.stdin.flush()
            supervisor.stdin.close()
        supervisor.wait(timeout=15)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_attach_to_workers_accepts_future_addresses() -> None:
    """`attach_to_workers` accepts ``Future[str]`` worker addresses.

    It gets a Handle from each Future and passes those Handles to Rust, which
    waits for the addresses before attaching, just as for plain string addresses.
    """
    from monarch._src.actor.future import Future

    procs = []
    workers = []
    for _i in range(2):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        env = {**os.environ}
        if "FB_XAR_INVOKED_NAME" in os.environ:
            env["PYTHONPATH"] = ":".join(sys.path)

        addr = f"tcp://127.0.0.1:{port}"
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys; from monarch.actor import run_worker_loop_forever; "
                f'run_worker_loop_forever(address={addr!r}, ca="trust_all_connections")',
            ],
            env=env,
        )
        procs.append(proc)
        # Pass a Future rather than a string to exercise address resolution.
        fut: Future[str] = Future._from_handle(_ready_handle(addr))
        workers.append(fut)

    try:
        # pyrefly: ignore [bad-argument-type]
        hosts = attach_to_workers(ca="trust_all_connections", workers=workers)
        am = hosts.spawn_procs(per_host={"gpus": 1}).spawn("rank", RankActor)
        ranks = sorted(v for _, v in am.get_rank.call().get().items())
        assert ranks == [0, 1]
        hosts.shutdown().get()
    finally:
        for proc in procs:
            proc.kill()
            proc.wait()


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_attach_starts_before_readiness_observation_and_survives_a_dropped_observer() -> (
    None
):
    with ExitStack() as cleanup:
        job = ProcessJob({"hosts": 1})
        job.apply()
        cleanup.callback(job.kill)
        addr = job._host_to_pid["hosts_0"].channel
        address_handle, completer = _new_handle_pair()
        address: Future[str] = Future._from_handle(address_handle)

        hosts = attach_to_workers(
            ca="trust_all_connections",
            workers=[address],
        )

        # The native attach has retained an observer of the pending address
        # before anybody observes host readiness.
        assert _handle_observer_count(completer) >= 2

        discarded = hosts.initialized
        with pytest.raises(TimeoutError):
            discarded.get(timeout=0.25)
        del discarded
        completer.set_result(addr)

        assert hosts.initialized.get(timeout=30) is True
        assert address.get(timeout=30) == addr
        assert hosts.initialized.get(timeout=30) is True
        assert hosts.shutdown().get(timeout=30) is None


@pytest.mark.timeout(60)
@isolate_in_subprocess
async def test_host_mesh_context_manager() -> None:
    """Tests that the HostMesh can be used as a context manager and that it runs
    shutdown on exit"""
    with scoped_state(ProcessJob({"hosts": 2}), cached_path=None) as state:
        async with state.hosts as hm:
            pm = hm.spawn_procs(per_host={"gpus": 2})
            am = pm.spawn("actor", RankActor)
            await am.get_rank.choose()
        # Ensure that other operations fail after shutdown.
        with pytest.raises(RuntimeError, match="HostMesh has already been shut down"):
            hm.spawn_procs(per_host={"gpus": 2})
        with pytest.raises(RuntimeError, match="HostMesh has already been shut down"):
            await hm.shutdown()


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_host_readiness_captures_the_creation_before_shutdown() -> None:
    job = ProcessJob({"hosts": 1})
    try:
        host = job.state(cached_path=None).hosts
        readiness = host.initialized
        host.shutdown().get(timeout=30)
        assert readiness.get(timeout=30) is True
        assert readiness.get(timeout=30) is True
        with pytest.raises(RuntimeError, match="HostMesh has already been shut down"):
            _ = host.initialized
    finally:
        job.kill()


@pytest.mark.timeout(60)
def test_shutdown_sliced_host_mesh_throws_exception() -> None:
    with scoped_state(ProcessJob({"hosts": 2}), cached_path=None) as state:
        hm = state.hosts
        assert hm.initialized.get(timeout=30) is True
        hm_sliced = hm.slice(hosts=1)
        sliced_inner = hm_sliced._inner_host_mesh
        assert sliced_inner is not None
        reference = sliced_inner.poll()
        assert reference is not None
        instance = context().actor_instance._as_rust()

        with pytest.raises(RuntimeError) as raw_shutdown_error:
            reference.shutdown(instance)
        assert type(raw_shutdown_error.value) is RuntimeError
        assert str(raw_shutdown_error.value) == (
            "cannot shut down `HostMesh` that is a reference instead of owned"
        )

        with pytest.raises(RuntimeError) as raw_stop_error:
            reference.stop(instance)
        assert type(raw_stop_error.value) is RuntimeError
        assert str(raw_stop_error.value) == (
            "cannot stop `HostMesh` that is a reference instead of owned"
        )

        with pytest.raises(RuntimeError) as public_shutdown_error:
            hm_sliced.shutdown().get(timeout=30)
        assert type(public_shutdown_error.value) is RuntimeError
        assert str(public_shutdown_error.value) == str(raw_shutdown_error.value)

        assert hm_sliced._inner_host_mesh is sliced_inner


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_shutdown_unpickled_host_mesh_throws_exception() -> None:
    with scoped_state(ProcessJob({"hosts": 2}), cached_path=None) as state:
        hm = state.hosts
        hm.initialized.get()
        hm_unpickled = cloudpickle.loads(cloudpickle.dumps(hm))
        with pytest.raises(RuntimeError):
            hm_unpickled.shutdown().get()


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_stop_and_reconnect() -> None:
    # Use a short message delivery timeout so we don't have to sleep 35 s
    # waiting for undeliverable-message errors to surface.
    with configured(message_delivery_timeout="5s"):
        job = ProcessJob({"hosts": 2})
        try:
            # First connection: spawn actors, verify they work.
            with scoped_state(job, cached_path=None) as state:
                hm = state.hosts
                pm = hm.spawn_procs(per_host={"gpus": 1})
                am = pm.spawn("actor", RankActor)
                pids = am.get_pid.call().get(timeout=30)
                assert len(pids) == 2
                pids = [pid for _, pid in pids.items()]

                order: list[str] = []
                call_through = _install_host_teardown_call_through(hm, order)
                flush_pending_spawns = hm._drain_pending_spawns

                async def record_drain() -> None:
                    order.append("drain")
                    await flush_pending_spawns()

                with patch.object(hm, "_drain_pending_spawns", record_drain):
                    # Stop terminates user procs but leaves workers available.
                    assert hm.stop().get(timeout=30) is None
                    assert order == ["drain", "native_stop"]
                    assert call_through.calls == ["stop"]
                    assert all(not is_process_running(pid) for pid in pids)

                    # Sleep past the message delivery timeout to ensure that no
                    # errors surface from undeliverable messages to dead
                    # procs/actors.
                    time.sleep(7)

                    # Reconnect after stop and use an actor before exercising
                    # any repeated-teardown behavior. This remains the ordinary
                    # stop-and-reconnect regression witness.
                    hm2 = job.state(cached_path=None).hosts
                    pm2 = hm2.spawn_procs(per_host={"gpus": 1})
                    am2 = pm2.spawn("actor", RankActor)
                    ranks2 = list(am2.get_rank.call().get(timeout=30).items())
                    assert len(ranks2) == 2

                    # The second stop and following shutdown both report
                    # success after the first stop consumed the native cell.
                    assert hm.stop().get(timeout=30) is None
                    assert hm.shutdown().get(timeout=30) is None
                    assert hm._inner_host_mesh is None

                    assert order == [
                        "drain",
                        "native_stop",
                        "drain",
                        "native_stop",
                        "drain",
                        "native_shutdown",
                    ]
                    assert call_through.calls == ["stop", "stop", "shutdown"]
                    # The call count proves that both stop requests reached the
                    # binding. Source inspection, not this seam, shows that only
                    # the first took the cell and ran the domain stop operation.
                    # It also shows that an overlapping second stop can return
                    # success while the first domain stop is still running;
                    # this sequential test does not exercise that overlap.

                    # This second call characterizes current empty-cell false
                    # success: the reported shutdown left the same workers and
                    # actor live. Revise this assertion when repeated teardown
                    # is corrected; the first call above remains the independent
                    # reconnect-after-stop regression.
                    assert list(am2.get_rank.call().get(timeout=30).items()) == ranks2

                # Shutdown: fully tear down and exit workers.
                hm2.shutdown().get(timeout=30)
        finally:
            job.kill()


def _restart_process_job_worker(proc_addr: str) -> "subprocess.Popen[bytes]":
    env = {**os.environ}
    if "FB_XAR_INVOKED_NAME" in os.environ:
        env["PYTHONPATH"] = ":".join(sys.path)
    return subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from monarch.actor import run_worker_loop_forever; "
            f"run_worker_loop_forever(address={proc_addr!r}, "
            'ca="trust_all_connections")',
        ],
        env=env,
        start_new_session=True,
        stdin=subprocess.DEVNULL,
    )


@pytest.mark.timeout(120)
@pytest.mark.parametrize("stop", ["shutdown", "kill"])
@isolate_in_subprocess
def test_attach_after_host_restart_at_same_address(stop: str) -> None:
    """A client can attach a new HostMesh to a host that was stopped and
    restarted at the same address with a new service ProcId, from the same
    client process.

    ``shutdown`` closes the client's channel to the host gracefully; ``kill``
    leaves it open on a stale session, as a crashed host would."""
    with configured(mesh_attach_config_timeout="15s"):
        job = ProcessJob({"hosts": 1})
        restarted: Optional["subprocess.Popen[bytes]"] = None
        try:
            hm = job.state(cached_path=None).hosts
            am = hm.spawn_procs(per_host={"gpus": 1}).spawn("actor", RankActor)
            actor_pids = list(am.get_pid.call().get(timeout=30).values())
            # Let the host ack everything the client sent.
            time.sleep(2)

            worker = job._host_to_pid["hosts_0"]
            if stop == "shutdown":
                assert hm.shutdown().get(timeout=30) is None
            else:
                for pid in [worker.pid, *actor_pids]:
                    os.kill(pid, signal.SIGKILL)
            deadline = time.monotonic() + 30
            while any(is_process_running(pid) for pid in [worker.pid, *actor_pids]):
                assert time.monotonic() < deadline, "worker did not exit"
                time.sleep(0.1)
            if stop == "kill":
                # Let the client see its connection to the killed host close.
                # A message written to that connection may have reached the
                # old host, so it is never re-posted to the restarted one: if
                # attach_to_workers writes resolve_proc there, it comes back
                # undeliverable.
                time.sleep(1)

            assert job._tmpdir is not None
            with suppress(FileNotFoundError):
                os.unlink(os.path.join(job._tmpdir, "hosts_0"))
            restarted = _restart_process_job_worker(worker.channel)
            hm2 = attach_to_workers(
                name="hosts", ca="trust_all_connections", workers=[worker.channel]
            )
            hm2.initialized.get(timeout=30)
            am2 = hm2.spawn_procs(per_host={"gpus": 1}).spawn("actor", RankActor)
            assert list(am2.get_rank.call().get(timeout=30).values()) == [0]
            hm2.shutdown().get(timeout=30)
        finally:
            if restarted is not None and restarted.poll() is None:
                os.killpg(restarted.pid, signal.SIGKILL)
                restarted.wait()
            job.kill()


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_stop_only_drains_own_mesh_procs() -> None:
    """Stopping one mesh should not kill procs belonging to another mesh
    on the same workers.

    Simulates the real scenario where the main process and the mount
    process each have their own HostMesh (with different names) connected
    to the same remote workers.
    """
    job = ProcessJob({"hosts": 2})

    # First mesh: simulate the main process.
    with scoped_state(job, cached_path=None) as state1:
        hm1 = state1.hosts
        pm1 = hm1.spawn_procs(per_host={"gpus": 1}, name="proc1")
        am1 = pm1.spawn("actor", RankActor)
        pids1 = list(am1.get_pid.call().get().values())
        assert len(pids1) == 2

        # Second mesh: simulate the mount process reconnecting. This
        # creates a new HostMesh with a different name via a second
        # state() call on the same job.
        state2 = job.state(cached_path=None)
        hm2 = state2.hosts
        pm2 = hm2.spawn_procs(per_host={"gpus": 1}, name="proc2")
        am2 = pm2.spawn("actor", RankActor)
        pids2 = list(am2.get_pid.call().get().values())
        assert len(pids2) == 2

        # Stop the first mesh — should only drain its own procs.
        hm1.stop().get()

        # Procs from mesh1 should be stopped.
        assert all(not is_process_running(pid) for pid in pids1)

        # Procs from mesh2 should still be alive.
        assert all(is_process_running(pid) for pid in pids2)

        # Clean up mesh2.
        hm2.shutdown().get()


class PidActor(Actor):
    @endpoint
    def get_pid(self) -> int:
        return os.getpid()


class CpuAffinityActor(Actor):
    @endpoint
    def get_affinity(self) -> List[int]:
        return sorted(os.sched_getaffinity(0))


def _parse_cpu_list(s: str) -> Set[int]:
    """Parse kernel CPU-list format (e.g. "0-3,8-11") into a set of ints."""
    cpus = set()
    for part in s.strip().split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_this_host_on_client_can_spawn_actual_os_processes() -> None:
    hm = this_host()
    assert not hm.is_fake_in_process
    am = hm.spawn_procs(per_host={"gpus": 4}).spawn("actor", PidActor)
    pids = am.get_pid.call().get()
    for pid in pids.values():
        assert pid != os.getpid()
    assert len(set(pids.values())) == 4


@pytest.mark.timeout(60)
def test_controllers_have_same_pid_as_client() -> None:
    pid_controller = get_or_spawn_controller(
        "pid_test_controllers_have_same_pid_as_client", PidActor
    ).get()
    assert pid_controller.get_pid.call_one().get() == os.getpid()


class PidActorController(Actor):
    @endpoint
    def spawn_pid_actor(self) -> PidActor:
        return this_host().spawn_procs(per_host={"gpus": 4}).spawn("pid", PidActor)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_this_host_on_controllers_can_spawn_actual_os_processes() -> None:
    pid_controller_0 = get_or_spawn_controller(
        "pid_test_this_host_on_controllers_0", PidActorController
    ).get()
    pid_controller_1 = get_or_spawn_controller(
        "pid_test_this_host_on_controllers_1", PidActorController
    ).get()
    pid_0 = pid_controller_0.spawn_pid_actor.call_one().get()
    pid_1 = pid_controller_1.spawn_pid_actor.call_one().get()
    pid_0_values = list(pid_0.get_pid.call().get().values())
    pid_1_values = list(pid_1.get_pid.call().get().values())
    assert pid_0_values != pid_1_values
    assert len(set(pid_0_values)) == 4
    assert len(set(pid_1_values)) == 4


@pytest.mark.timeout(60)
def test_root_client_does_not_leak_host_meshes() -> None:
    orig_get_client_context = _client_context.get
    with patch.object(_client_context, "get") as mock_get_client_context:
        mock_get_client_context.side_effect = orig_get_client_context

        def sync_sleep_then_context():
            # Free-threaded 3.14 threads inherit the creator's context by
            # default; clear it so each thread takes the fresh-context path.
            _context.set(None)
            time.sleep(0.1)
            context()

        threads = []
        for _ in range(100):
            t = threading.Thread(target=sync_sleep_then_context)
            t.start()
            threads.append(t)

        for t in threads:
            t.join()

        assert mock_get_client_context.call_count == 100


@pytest.mark.timeout(60)
def test_spawn_procs_proc_bind_length_mismatch() -> None:
    with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
        host = state.hosts
        with pytest.raises(
            ValueError,
            match=r"proc_bind length \(1\) must equal procs_per_host \(4\)",
        ):
            host.spawn_procs(
                per_host={"gpus": 4},
                proc_bind=[{"cpunodebind": "0"}],
            )


@pytest.mark.timeout(120)
def test_spawn_procs_with_numactl_bind() -> None:
    numa_node0 = pathlib.Path("/sys/devices/system/node/node0")
    if not numa_node0.exists():
        pytest.skip("NUMA node0 not available")
    if shutil.which("numactl") is None:
        pytest.skip("numactl binary not found")

    node0_cpus = _parse_cpu_list((numa_node0 / "cpulist").read_text())
    assert node0_cpus, "node0 has no CPUs"

    with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
        host = state.hosts
        proc_mesh = host.spawn_procs(
            name="numa_bound",
            per_host={"gpus": 2},
            proc_bind=[{"cpunodebind": "0"}, {"cpunodebind": "0"}],
        )
        am = proc_mesh.spawn("affinity", CpuAffinityActor)
        affinities = am.get_affinity.call().get()
        for rank, cpus in affinities.items():
            cpu_set = set(cpus)
            assert cpu_set, f"rank {rank} has empty affinity"
            assert cpu_set <= node0_cpus, (
                f"rank {rank} affinity {cpu_set} is not a subset of node0 CPUs {node0_cpus}"
            )


@pytest.mark.timeout(120)
def test_spawn_procs_with_taskset_bind() -> None:
    if not hasattr(os, "sched_getaffinity"):
        pytest.skip("os.sched_getaffinity not available on this platform")
    available = sorted(os.sched_getaffinity(0))
    if len(available) < 2:
        pytest.skip("fewer than 2 CPUs available")

    cpu_a = available[0]
    cpu_b = available[1]

    with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
        host = state.hosts
        proc_mesh = host.spawn_procs(
            name="taskset_bound",
            per_host={"gpus": 2},
            proc_bind=[{"cpus": str(cpu_a)}, {"cpus": str(cpu_b)}],
        )
        am = proc_mesh.spawn("affinity", CpuAffinityActor)
        affinities = am.get_affinity.call().get()
        observed = {frozenset(cpus) for cpus in affinities.values()}
        assert observed == {frozenset({cpu_a}), frozenset({cpu_b})}, (
            f"expected affinities {{{cpu_a}}} and {{{cpu_b}}}, got {affinities}"
        )


class WrapperMarkerActor(Actor):
    """Returns the PID stamped by the wrapper executable."""

    @endpoint
    def get_wrapper_pid(self) -> str:
        return os.environ.get("PYTHON_WRAPPER_PID", "")

    @endpoint
    def spawn_inner(self) -> "WrapperMarkerActor":
        """Spawns a new proc via this_host() to test recursive propagation."""
        return (
            this_host()
            .spawn_procs(per_host={"procs": 1})
            .spawn("inner_marker", WrapperMarkerActor)
        )


def _make_python_wrapper() -> str:
    """
    Write a shell wrapper that stamps PYTHON_WRAPPER_PID=$$ (the wrapper
    shell's PID) and execs to the real Python interpreter.

    Using the PID rather than a plain boolean means each wrapper invocation
    produces a *different* value.  The recursive test can therefore verify
    that the wrapper ran a second time (producing a different PID) rather than
    just inheriting the first PID from the parent process environment.
    """
    real_python = sys.executable
    tmpdir = tempfile.mkdtemp(prefix="monarch_test_python_exe_")
    wrapper_path = os.path.join(tmpdir, "python_wrapper")
    with open(wrapper_path, "w") as f:
        f.write(
            textwrap.dedent(
                f"""\
                #!/bin/sh
                export PYTHON_WRAPPER_PID=$$
                exec {real_python} "$@"
                """
            )
        )
    os.chmod(wrapper_path, stat.S_IRWXU | stat.S_IRGRP | stat.S_IXGRP)
    return wrapper_path


class CudaVisibleDevicesActor(Actor):
    @endpoint
    def get_cuda_visible_devices(self) -> str:
        return os.environ.get("CUDA_VISIBLE_DEVICES", "")


def test_default_bootstrap_cmd_inherits_host_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MONARCH_BOOTSTRAP_ENV_TEST", "present")

    cmd = default_bootstrap_cmd()

    assert cmd.inherit_env
    # The caller's environment must not be copied into the command, since it
    # would override the environment of the remote host that spawns the proc.
    assert "MONARCH_BOOTSTRAP_ENV_TEST" not in cmd.env


def test_bootstrap_command_with_env_preserves_inherit_env() -> None:
    cmd = BootstrapCommand("/bin/true", None, [], {"A": "1"}, inherit_env=False)

    derived = cmd.with_env({"B": "2"})

    assert not derived.inherit_env
    assert derived.env == {"A": "1", "B": "2"}
    assert BootstrapCommand("/bin/true", None, [], {}).inherit_env


def test_bootstrap_command_with_env_none_removes() -> None:
    cmd = BootstrapCommand("/bin/true", None, [], {"A": "1", "B": "2"})

    derived = cmd.with_env({"A": None, "C": None})

    assert derived.env == {"A": None, "B": "2", "C": None}
    assert cmd.env == {"A": "1", "B": "2"}
    # A later value restores a removed variable.
    assert derived.with_env({"A": "3"}).env == {"A": "3", "B": "2", "C": None}


def test_bootstrap_command_accepts_mappings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONARCH_BOOTSTRAP_MAPPING_TEST", "present")
    cmd = BootstrapCommand("/bin/true", None, [], MappingProxyType({"A": None}))

    assert cmd.env == {"A": None}
    assert cmd.with_env(os.environ).env["MONARCH_BOOTSTRAP_MAPPING_TEST"] == "present"
    cmd.env = MappingProxyType({"B": "1"})
    assert cmd.env == {"B": "1"}
    non_string_env = {"A": 1}
    with pytest.raises(TypeError):
        # pyrefly: ignore [bad-argument-type]
        BootstrapCommand("/bin/true", None, [], non_string_env)


class EnvVarActor(Actor):
    @endpoint
    def get_env(self, key: str) -> Optional[str]:
        return os.environ.get(key)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_bootstrap_command_inherits_and_removes_env() -> None:
    os.environ["MONARCH_BOOTSTRAP_INHERIT_TEST"] = "inherited"
    os.environ["MONARCH_BOOTSTRAP_REMOVE_TEST"] = "inherited"

    cmd = default_bootstrap_cmd().with_env({"MONARCH_BOOTSTRAP_REMOVE_TEST": None})
    pm = this_host().spawn_procs(per_host={"procs": 1}, bootstrap_command=cmd)
    am = pm.spawn("env_probe", EnvVarActor)

    assert am.get_env.call_one("MONARCH_BOOTSTRAP_INHERIT_TEST").get() == "inherited"
    assert am.get_env.call_one("MONARCH_BOOTSTRAP_REMOVE_TEST").get() is None


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_bootstrap_command_without_inherited_env() -> None:
    sentinel = "MONARCH_BOOTSTRAP_HOST_ONLY"
    os.environ[sentinel] = "host"
    os.environ.pop("MONARCH_BOOTSTRAP_RANK", None)
    base = default_bootstrap_cmd()
    # Keep the bootstrap's launch environment, but omit the host-only variable.
    # The entrypoint override must win over the controller's own environment.
    env: dict[str, str | None] = {
        key: value for key, value in os.environ.items() if key != sentinel
    }
    env.update(base.env)
    env["MONARCH_BOOTSTRAP_EXPLICIT"] = "command"
    cmd = base.with_env(env)
    cmd.inherit_env = False
    host = this_host()

    def per_rank(point: Point) -> BootstrapCommand:
        return cmd.with_env({"MONARCH_BOOTSTRAP_RANK": str(point.rank)})

    for command in (cmd, per_rank):
        pm = host.spawn_procs(per_host={"procs": 2}, bootstrap_command=command)
        try:
            am = pm.spawn("env_probe", EnvVarActor)
            assert list(am.get_env.call(sentinel).get(timeout=20).values()) == [
                None,
                None,
            ]
            assert list(
                am.get_env.call("MONARCH_BOOTSTRAP_EXPLICIT").get(timeout=20).values()
            ) == ["command", "command"]
            ranks = list(
                am.get_env.call("MONARCH_BOOTSTRAP_RANK").get(timeout=20).values()
            )
            if callable(command):
                assert set(ranks) == {"0", "1"}
            else:
                assert ranks == [None, None]
        finally:
            pm.stop().get(timeout=10)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_reports_bootstrap_callable_errors_at_call() -> None:
    host = this_host()
    error = RuntimeError("bootstrap command failed")

    def raising_command(point: Point) -> BootstrapCommand:
        raise error

    with pytest.raises(RuntimeError, match="bootstrap command failed") as raised:
        host.spawn_procs(per_host={"procs": 2}, bootstrap_command=raising_command)
    assert raised.value is error

    def wrong_type(point: Point) -> Any:
        return "/bin/true"

    with pytest.raises(TypeError, match="must return BootstrapCommand"):
        host.spawn_procs(per_host={"procs": 2}, bootstrap_command=wrong_type)


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_bootstrap_command_uses_remote_host_environment() -> None:
    """Procs inherit their own host's environment, not the controller's."""
    os.environ["MONARCH_ENV_SHARED"] = "controller"
    os.environ["MONARCH_ENV_CONTROLLER_ONLY"] = "controller"
    os.environ.pop("MONARCH_ENV_HOST_ONLY", None)

    worker_env = {
        k: v for k, v in os.environ.items() if k != "MONARCH_ENV_CONTROLLER_ONLY"
    }
    worker_env["MONARCH_ENV_SHARED"] = "host"
    worker_env["MONARCH_ENV_HOST_ONLY"] = "host"
    worker_env["MONARCH_ENV_REMOVED"] = "host"
    if "FB_XAR_INVOKED_NAME" in os.environ:
        worker_env["PYTHONPATH"] = ":".join(sys.path)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    addr = f"tcp://127.0.0.1:{port}"
    worker = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from monarch.actor import run_worker_loop_forever; "
            f'run_worker_loop_forever(address={addr!r}, ca="trust_all_connections")',
        ],
        env=worker_env,
    )

    try:
        # pyrefly: ignore [bad-argument-type]
        hosts = attach_to_workers(ca="trust_all_connections", workers=[addr])
        cmd = default_bootstrap_cmd().with_env(
            {"MONARCH_ENV_REMOVED": None, "MONARCH_ENV_SET": "command"}
        )
        am = hosts.spawn_procs(per_host={"procs": 1}, bootstrap_command=cmd).spawn(
            "env_probe", EnvVarActor
        )

        def get(key: str) -> Optional[str]:
            return am.get_env.call_one(key).get()

        assert get("MONARCH_ENV_SHARED") == "host"
        assert get("MONARCH_ENV_HOST_ONLY") == "host"
        assert get("MONARCH_ENV_CONTROLLER_ONLY") is None
        assert get("MONARCH_ENV_REMOVED") is None
        assert get("MONARCH_ENV_SET") == "command"
        hosts.shutdown().get()
    finally:
        worker.kill()
        worker.wait()


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_with_bootstrap_command() -> None:
    from monarch._src.actor.host_mesh import default_bootstrap_cmd

    hm = this_host()

    # Use with_env to customize the bootstrap command
    base = default_bootstrap_cmd()
    cmd = base.with_env({"CUDA_VISIBLE_DEVICES": "3"})

    pm = hm.spawn_procs(per_host={"gpus": 1}, bootstrap_command=cmd)
    am = pm.spawn("cuda_marker", CudaVisibleDevicesActor)
    assert am.get_cuda_visible_devices.call_one().get() == "3"

    # A second spawn without bootstrap_command must not inherit the previous
    # spawn's env, confirming that with_env is non-mutating on the HostMesh.
    pm_no_env = hm.spawn_procs(per_host={"gpus": 1})
    am_no_env = pm_no_env.spawn("cuda_marker_default", CudaVisibleDevicesActor)
    assert am_no_env.get_cuda_visible_devices.call_one().get() != "3"


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_spawn_procs_with_bootstrap_command_callable() -> None:
    from monarch._rust_bindings.monarch_hyperactor.host_mesh import BootstrapCommand
    from monarch._src.actor.host_mesh import default_bootstrap_cmd

    hm = this_host()
    caller_thread = threading.get_ident()
    visited: list[int] = []

    def per_rank_bootstrap(point: Point) -> BootstrapCommand:
        assert threading.get_ident() == caller_thread
        visited.append(point.rank)
        base = default_bootstrap_cmd()
        return base.with_env({"CUDA_VISIBLE_DEVICES": str(point["gpus"])})

    pm = hm.spawn_procs(per_host={"gpus": 2}, bootstrap_command=per_rank_bootstrap)
    assert visited == [0, 1], "commands must be computed before spawn_procs returns"
    am = pm.spawn("cuda_per_rank", CudaVisibleDevicesActor)
    observed = sorted(am.get_cuda_visible_devices.call().get().values())
    assert observed == ["0", "1"]


@pytest.mark.timeout(60)
@isolate_in_subprocess
def test_with_python_executable() -> None:
    wrapper_path = _make_python_wrapper()
    modified_host = this_host().with_python_executable(wrapper_path)

    # Direct spawn: proc should be launched via the wrapper; wrapper PID is set.
    am = modified_host.spawn_procs(per_host={"procs": 1}).spawn(
        "marker", WrapperMarkerActor
    )
    direct_pid = am.get_wrapper_pid.call_one().get()
    assert direct_pid != "", "wrapper was not executed for direct spawn"

    # Recursive spawn: actor calls this_host().spawn_procs() and the inner proc
    # should also be launched via the wrapper — proving the bootstrap command is
    # stored on the HostMeshRef and propagated.  The wrapper PID must differ
    # from the direct-spawn PID, ruling out simple env-var inheritance.
    inner_am = am.spawn_inner.call_one().get()
    inner_pid = inner_am.get_wrapper_pid.call_one().get()
    assert inner_pid != "", "wrapper was not executed for recursive spawn"
    assert inner_pid != direct_pid, (
        "recursive spawn inherited PID instead of re-running wrapper"
    )


class DuplexProcessJob(ProcessJob):
    """ProcessJob that also exposes a duplex socket on the first host.

    The duplex address is available via ``duplex_addr`` after calling
    ``state()``.  Pass this value to ``attach(...)`` before the
    first ``context()`` call so the client bootstraps by attaching to
    the worker.
    """

    def __init__(
        self,
        meshes: Optional[Dict[str, int]] = None,
        env: Optional[Dict[str, str]] = None,
    ) -> None:
        super().__init__(meshes or {"hosts": 1}, env)
        self._duplex_addr: Optional[str] = None

    def _create(self, client_script: Optional[str]) -> None:
        if client_script is not None:
            raise RuntimeError("DuplexProcessJob cannot run batch-mode scripts")

        self._tmpdir = tempfile.mkdtemp(prefix="monarch_duplex_job_")

        first_proc: Optional["subprocess.Popen[bytes]"] = None
        for mesh_name, count in self._meshes.items():
            for i in range(count):
                host_key = f"{mesh_name}_{i}"
                addr = f"ipc://{self._tmpdir}/{host_key}"
                worker_env = {**os.environ, "HYPERACTOR_PROCESS_NAME": host_key}
                if self._env is not None:
                    worker_env.update(self._env)

                cmd = [
                    sys.executable,
                    "-c",
                    "from monarch.actor import run_worker_loop_forever; "
                    f"run_worker_loop_forever(address={addr!r}, "
                    'ca="trust_all_connections")',
                ]
                proc = subprocess.Popen(cmd, env=worker_env, start_new_session=True)
                first_proc = first_proc or proc
                self._host_to_pid[host_key] = ProcessState(proc.pid, addr)

        # Wait for the first worker's frontend socket to appear.
        # The duplex server is now on the same address as the frontend.
        # Worker start-up can wait on configuration services before binding,
        # so allow the 60 s attach gives a host (MESH_ATTACH_CONFIG_TIMEOUT),
        # and fail at once if the worker exits.
        first_key = f"{next(iter(self._meshes))}_0"
        assert self._tmpdir is not None and first_proc is not None
        sock_path = os.path.join(self._tmpdir, first_key)
        deadline = time.monotonic() + 60
        while not os.path.exists(sock_path):
            if first_proc.poll() is not None:
                self._kill()
                raise RuntimeError(
                    f"worker exited with code {first_proc.returncode} "
                    "before its frontend socket appeared"
                )
            if time.monotonic() >= deadline:
                self._kill()
                raise RuntimeError("frontend socket did not appear in time")
            time.sleep(0.05)
        # The duplex addr is the first worker's frontend (they share
        # the same address now). Use ipc:// format for zmq URL parsing.
        self._duplex_addr = f"ipc://{sock_path}"

    @property
    def duplex_addr(self) -> str:
        """Native-format ChannelAddr for the first worker's frontend/duplex address."""
        if self._duplex_addr is None:
            raise RuntimeError("call apply() first to start the worker")
        return self._duplex_addr

    @property
    def frontend_socket_path(self) -> str:
        """Filesystem path of the first worker's frontend Unix socket."""
        tmpdir = self._tmpdir
        if tmpdir is None:
            raise RuntimeError("call apply() first to start the worker")
        first_key = f"{next(iter(self._meshes))}_0"
        return os.path.join(tmpdir, first_key)


class EchoActor(Actor):
    """Replies with the message it receives."""

    @endpoint
    async def echo(self, msg: str) -> str:
        return msg

    @endpoint
    async def getenv(self, name: str) -> Optional[str]:
        return os.environ.get(name)


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_attached_client_samples_its_own_host() -> None:
    """An attached client's host samplers run in the client process.

    The hostname is patched only in this process, so rows sampled by the
    worker the client attaches through would carry the real hostname.
    """
    job = DuplexProcessJob()
    job.apply()
    try:
        attach(job.duplex_addr)
        with patch.object(
            host_metrics_actor, "socket", SimpleNamespace(gethostname=lambda: "client")
        ):
            collector = context().actor_instance.proc_mesh.spawn(
                "telemetry",
                TelemetryActor,
                f"attach_sampling_{uuid.uuid4().hex}",
                0,
                0.2,
                0.0,
            )
            assert collector.activate.call_one().get()
            engine = QueryEngine(collector)
            deadline = time.monotonic() + 30
            hostnames: list[str] = []
            while not hostnames and time.monotonic() < deadline:
                time.sleep(0.2)
                hostnames = (
                    engine.query("SELECT DISTINCT hostname FROM host_metrics")
                    .column("hostname")
                    .to_pylist()
                )
        assert hostnames == ["client"]
    finally:
        job.kill()


class _RdmaSingletonProbe(Actor):
    """Creates one RDMA buffer and reports which manager served it.

    The reply is (manager actor address, remote buffer id). The id comes
    from the per-manager sequence in `RdmaManagerActor`, so consecutive
    buffers from the same manager instance get consecutive ids, while a
    fresh manager restarts at 0. That makes "same singleton instance"
    observable from Python even though the manager's address (a per-proc
    singleton name) would be identical after a hypothetical recreation on
    the same proc.
    """

    def __init__(self) -> None:
        self.data = bytearray(b"rdma-singleton-probe!")
        self.buffer = None

    @endpoint
    async def create_buffer(self) -> tuple[str, int]:
        import re

        from monarch.rdma import RDMABuffer

        self.buffer = RDMABuffer(memoryview(self.data))
        # The native buffer's Debug form carries `id: N`, the manager-local
        # registration sequence number.
        match = re.search(r"\bid: (\d+)", repr(self.buffer._buffer))
        assert match is not None, repr(self.buffer._buffer)
        return (self.buffer.owner, int(match.group(1)))


@pytest.mark.timeout(120)
@isolate_in_subprocess
async def test_client_attach_addr() -> None:
    """Verify ``attach(...)`` causes the client to bootstrap by
    attaching to the worker, and that subsequent mesh operations route
    exclusively over the duplex channel.

    After bootstrapping and attaching the host mesh we remove the worker's frontend
    socket from the filesystem.  Any subsequent client-side messaging that
    accidentally tries to dial the frontend will fail, proving that
    endpoint calls, replies, and undeliverable bounces travel exclusively
    over the duplex channel.
    """
    job = DuplexProcessJob()
    # Start the worker (so its duplex address exists) and attach the
    # client to it BEFORE anything bootstraps the client context —
    # `scoped_state(job)` connects via `attach_to_workers`, which would
    # otherwise bootstrap the client unattached.
    job.apply()
    attach(job.duplex_addr)
    with scoped_state(job, cached_path=None) as state:
        context()

        hm = state.hosts
        assert hm is not None
        await hm.initialized

        # Remove the worker's frontend socket.  The client should
        # never need to dial the frontend — all communication
        # flows through the duplex channel.  If anything on the
        # client side accidentally tries to connect to the
        # frontend, it will fail.
        frontend = job.frontend_socket_path
        assert os.path.exists(frontend)
        os.remove(frontend)
        assert not os.path.exists(frontend)

        # (a) Spawn ProcMesh and ActorMesh.
        pm = hm.spawn_procs(per_host={"workers": 2})
        assert pm is not None

        am = pm.spawn("echo", EchoActor)

        # (b) Send messages to the actor mesh.
        results = await am.echo.call("hello")

        # (c) Get replies back.
        for val in results.values():
            assert val == "hello"


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_client_attach_addr_this_host_and_this_proc() -> None:
    """After bootstrapping with ``attach(...)``, ``this_host()``
    returns the host-local mesh on this machine (not the attached host)
    and ``this_proc()`` returns the local client proc whose gateway is
    now connected to the remote gateway. The local client procs remain
    on this machine; the remote gateway holds routes back to them
    through the via duplex. ``this_host()`` keeps its ``"on this
    machine"`` meaning so that ``this_host().spawn_procs()`` always
    spawns local procs; to drive procs on the attached host, use the
    separate ``HostMesh`` returned by the job."""
    job = DuplexProcessJob()
    # Attach the client to the worker before any client bootstrap (see
    # test_client_attach_addr).
    job.apply()
    attach(job.duplex_addr)
    with scoped_state(job, cached_path=None):
        context()

        proc = this_proc()
        assert proc is not None
        host = this_host()
        assert host is not None
        assert host.region == proc.host_mesh.region

        # Verify the meshes are usable by spawning an actor.
        am = proc.spawn("echo2", EchoActor)
        result = am.echo.call_one("ping").get()
        assert result == "ping"


class _LoopbackHTTPConnection(http.client.HTTPConnection):
    """Reach the local test server without requiring hostname DNS."""

    def connect(self) -> None:
        self.sock = socket.create_connection(
            ("localhost", self.port), timeout=self.timeout
        )


class _LoopbackHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(_LoopbackHTTPConnection, req)


class _LoopbackHTTPSConnection(http.client.HTTPSConnection):
    """Connect locally and verify the certificate against the URL's hostname."""

    # Set by HTTPSConnection, with the CA and client credentials supplied below.
    _context: ssl.SSLContext

    def connect(self) -> None:
        # Keep the URL's hostname for TLS SNI and certificate verification.
        sock = socket.create_connection(("localhost", self.port), timeout=self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


class _LoopbackHTTPSHandler(urllib.request.HTTPSHandler):
    """Use loopback for this test's HTTPS requests without disabling TLS checks."""

    # Set by HTTPSHandler and passed unchanged to each HTTPS connection.
    _context: ssl.SSLContext

    def https_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        return self.do_open(_LoopbackHTTPSConnection, req, context=self._context)


def _admin_get(base: str, ref: str) -> Dict[str, Any]:
    """Read local admin JSON, preserving HTTPS hostname verification."""
    ca = "/var/facebook/rootcanal/ca.pem"
    ctx = ssl.create_default_context(cafile=ca if os.path.exists(ca) else None)
    if base.startswith("https"):
        cert = "/var/facebook/x509_identities/server.pem"
        if os.path.exists(cert):
            ctx.load_cert_chain(cert, cert)
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _LoopbackHTTPHandler(),
        _LoopbackHTTPSHandler(context=ctx),
    )
    url = f"{base}/v1/{urllib.parse.quote(ref, safe='')}"
    with opener.open(url, timeout=10) as resp:
        return json.loads(resp.read())


def test_admin_http_uses_ipv4_loopback() -> None:
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ready": true}')

    with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.timeout = 2
        worker = threading.Thread(target=server.handle_request)
        worker.start()
        try:
            assert _admin_get(
                f"http://unresolvable-admin-host.invalid:{server.server_port}", "root"
            ) == {"ready": True}
        finally:
            worker.join(3)
        assert not worker.is_alive()


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_admin_lists_attached_worker_host() -> None:
    """An attached client reaches the network through the worker's
    address, so the client's host and the worker's host share one
    channel address. The admin must still list both hosts and show the
    worker's procs under the worker's host."""
    job = DuplexProcessJob()
    job.apply()
    attach(job.duplex_addr)
    with scoped_state(job, cached_path=None) as state:
        context()
        procs = state.hosts.spawn_procs(per_host={"workers": 1}, name="attached")
        procs.spawn("echo", EchoActor).echo.call("ready").get()

        base, _ = _spawn_admin([state.hosts], admin_addr="[::]:0").get()

        root = _admin_get(base, "root")
        assert root["properties"]["Root"]["num_hosts"] == 2, root["children"]

        if base.startswith("https://"):
            # Loopback reaches the server, but the client must still reject its
            # certificate for a hostname it doesn't cover.
            parsed = urllib.parse.urlsplit(base)
            wrong_host = parsed._replace(
                netloc=f"wrong-admin-host.invalid:{parsed.port}"
            ).geturl()
            with pytest.raises(urllib.error.URLError) as error:
                _admin_get(wrong_host, "root")
            assert isinstance(error.value.reason, ssl.SSLCertVerificationError)

        owners = []
        for host_ref in root["children"]:
            for proc_ref in _admin_get(base, host_ref)["children"]:
                if proc_ref.startswith("attached"):
                    owners.append(host_ref)
                    assert _admin_get(base, proc_ref)["parent"] == host_ref
        assert len(owners) == 1, owners


class RelayActor(Actor):
    """Forwards a call to a target actor; used to test reverse reachability."""

    def __init__(self, target):
        self._target = target

    @endpoint
    async def relay(self, msg: str) -> str:
        return await self._target.echo.call_one(msg)


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_client_attach_service_instance_spawns_on_client_host() -> None:
    worker_marker = "MONARCH_TEST_ATTACHED_WORKER"
    assert worker_marker not in os.environ
    job = DuplexProcessJob(env={worker_marker: "1"})
    job.apply()
    attach(job.duplex_addr)
    with scoped_state(job, cached_path=None):
        context()

        local_echo = (
            this_host()
            .spawn_procs(per_host={"local": 1})
            .spawn("local_echo", EchoActor)
        )
        assert local_echo.getenv.call_one(worker_marker).get() is None


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_client_attach_addr_this_host_spawns_locally() -> None:
    """After attaching, ``this_host().spawn_procs()`` spawns procs on
    this machine.  Procs spawned this way are reachable from the
    client (forward) and from procs running on the attached host
    (reverse), demonstrating that addresses route both ways."""
    job = DuplexProcessJob()
    # Attach the client to the worker before any client bootstrap (see
    # test_client_attach_addr).
    job.apply()
    attach(job.duplex_addr)
    with scoped_state(job, cached_path=None) as state:
        context()

        # this_host() spawns procs on this machine, not on the
        # attached host.
        local_pm = this_host().spawn_procs(per_host={"local": 1})
        local_echo = local_pm.spawn("local_echo", EchoActor)

        # client -> local procs reachable.
        assert local_echo.echo.call_one("from-client").get() == "from-client"

        # remote -> local procs reachable: a relay actor on the
        # attached job's host calls back into the local actor
        # mesh.
        remote_pm = state.hosts.spawn_procs(per_host={"remote": 1})
        relay = remote_pm.spawn("relay", RelayActor, local_echo)
        assert relay.relay.call_one("through-remote").get() == "through-remote"


@requires_native_rdma
@pytest.mark.timeout(300)
def test_rdma_singleton_survives_requester_and_resets_with_host() -> None:
    """The per-proc `rdma_manager` singleton is owned by the host.

    The first request comes from an actor that is then stopped; the
    singleton must persist (a second actor on the same proc is served by
    the same manager instance, proven by its buffer-id sequence
    continuing). Destroying the host and allocating a new one must yield a
    new singleton (fresh id sequence at a new address).
    """

    def run_on_fresh_host() -> tuple[tuple[str, int], tuple[str, int]]:
        with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
            pm = state.hosts.spawn_procs(per_host={"procs": 1})
            requester = pm.spawn("rdma_singleton_first", _RdmaSingletonProbe)
            first = requester.create_buffer.call_one().get()
            # Stop the actor whose request created the singleton. The
            # manager is host-owned, so it must outlive its requester.
            requester.stop().get()

            second_actor = pm.spawn("rdma_singleton_second", _RdmaSingletonProbe)
            second = second_actor.create_buffer.call_one().get()
            return first, second

    with configured(
        rdma_disable_ibverbs=True,
        rdma_allow_tcp_fallback=True,
        rdma_ibverbs_target="",
    ):
        (owner1, id1), (owner2, id2) = run_on_fresh_host()
        assert owner1 == owner2, (
            "both requesters on one host must be served by the same manager address"
        )
        assert id2 == id1 + 1, (
            "the singleton must persist across its first requester's stop: "
            f"expected the buffer-id sequence to continue, got {id1} then {id2}"
        )

        (owner3, id3), (owner4, id4) = run_on_fresh_host()
        assert owner3 == owner4
        assert owner3 != owner1, "a recreated host must run a new singleton"
        assert id3 == 0 and id4 == 1, (
            "the new host's manager must restart its buffer-id sequence, "
            f"got {id3} then {id4}"
        )
