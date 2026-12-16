# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

import asyncio
import contextlib
import fcntl
import importlib
import math
import os
import pathlib
import pickle
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import types
from dataclasses import dataclass
from typing import cast, Dict, Optional, Sequence
from unittest.mock import ANY, MagicMock, patch

import monarch._src.job._job_sidecar_worker as js_worker
import monarch._src.job.job_components as jc
import monarch._src.job.job_sidecar as js
import monarch._src.job.mount_config as mc
import psutil
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor.handle import (
    _new_handle_pair,
    Handle,
    WouldBlockRuntime,
)
from monarch._rust_bindings.monarch_hyperactor.proc import ProcId, Uid
from monarch._rust_bindings.monarch_hyperactor.runtime import _is_in_tokio_runtime
from monarch._rust_bindings.monarch_hyperactor.testing import (
    _call_in_tokio_context,
    _make_handle_probe,
)
from monarch._src.actor.future import _ready_handle
from monarch._src.actor.returns_future import returns_future
from monarch._src.gather_mount.gather_mount import _CLOSE_TIMEOUT_S, GatherMount

# Import directly from _src since job module isn't properly exposed
from monarch._src.job.job import (
    BatchJob,
    exec_command,
    job_load,
    job_loads,
    JobState,
    JobTrait,
    LocalJob,
    MeshAdminConfig,
    ProcessState,
    TelemetryConfig,
)
from monarch._src.job.job_components import JobComponent, JobComponents, MountComponent
from monarch._src.job.mount_config import Mounts, MountsHandle
from monarch._src.job.once_daemon import (
    _LockRecord,
    _Shutdown,
    _wait_for_pid_exit,
    _wait_for_socket,
    _write_record,
    daemon_log_path,
    find_daemon,
    OnceDaemon,
)
from monarch._src.job.process import ProcessJob
from monarch.actor import context as current_context, Future, HostMesh
from monarch.config import configured, get_global_config
from scoped_state import scoped_state


def test_explicit_uid_values_are_instance_identities() -> None:
    first = ProcId(Uid.instance_from_value(12, "service"))
    second = ProcId(Uid.instance_from_value(13, "service"))

    assert isinstance(first, ProcId)
    assert first != second
    assert first.label == "service"
    assert first.uid.is_instance
    assert ProcId.from_string(str(first)) == first
    assert pickle.loads(pickle.dumps(first)) == first


def _append_line(path: str, line: str) -> None:
    with open(path, "a") as f:
        f.write(line + "\n")


@dataclass
class _RecordingMountHandle:
    name: str
    log_path: str

    def refresh(self) -> None:
        _append_line(self.log_path, f"refresh:{self.name}")

    def close(self) -> None:
        _append_line(self.log_path, f"close:{self.name}")


@dataclass
class _RecordingMounts:
    name: str
    log_path: str

    def open(self, host_meshes: dict[str, object]) -> _RecordingMountHandle:
        _append_line(self.log_path, f"open:{self.name}:{','.join(host_meshes)}")
        return _RecordingMountHandle(self.name, self.log_path)


class _FailingMounts:
    def open(self, _host_meshes: dict[str, object]) -> None:
        raise RuntimeError("mount open failed")


@dataclass
class _RetryingMountHandle:
    marker_path: str

    def refresh(self) -> None:
        pass

    def close(self) -> None:
        if not os.path.exists(self.marker_path):
            pathlib.Path(self.marker_path).touch()
            raise OSError("mount busy")


@dataclass
class _RetryingMounts:
    marker_path: str

    def open(self, _host_meshes: dict[str, object]) -> _RetryingMountHandle:
        return _RetryingMountHandle(self.marker_path)


def _send_sidecar_request(socket_path: str, message: object) -> object:
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        client.connect(socket_path)
        # @lint-ignore PYTHONPICKLEISBAD
        client.sendall(pickle.dumps(message))
        # @lint-ignore PYTHONPICKLEISBAD
        return pickle.load(client.makefile("rb"))
    finally:
        client.close()


def _send_sidecar_shutdown(socket_path: str) -> None:
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        client.connect(socket_path)
        # @lint-ignore PYTHONPICKLEISBAD
        client.sendall(pickle.dumps(_Shutdown()))
    finally:
        client.close()


class MockJobTrait(JobTrait):
    """
    Mock implementation of JobTrait for testing purposes.
    """

    def __init__(
        self,
        host_names: Sequence[str] = ("default",),
        compatible_specs=None,
    ):
        """
        Initialize a mock job trait.

        Args:
            host_names: Names of host meshes to create in the state
            compatible_specs: List of specs this job is compatible with, or None if compatible with all
        """
        super().__init__()
        self._host_names = host_names
        self._compatible_specs = compatible_specs
        # Track mock state for testing
        self.create_called = False
        self.create_args = None
        self.kill_called = False

    def _state(self) -> JobState:
        """Return a mock job state with fake host meshes."""
        mock_hosts: Dict[str, HostMesh] = {}

        class MockHostMesh:
            def __init__(self, name, python_executable=None):
                self.name = name
                self.python_executable = python_executable

            def __repr__(self):
                return f"MockHostMesh({self.name})"

            def with_python_executable(self, python_executable):
                return MockHostMesh(self.name, python_executable)

        for name in self._host_names:
            mock_hosts[name] = cast("HostMesh", MockHostMesh(name))

        return JobState(mock_hosts)

    def _create(self, client_script: Optional[str] = None):
        """Mock implementation that tracks the creation call."""
        self.create_called = True
        self.create_args = client_script

    def can_run(self, spec: "JobTrait") -> bool:
        """
        Check if this mock job can run the given spec.

        If compatible_specs was provided, check if the spec is in the list.
        Otherwise, just return True.
        """
        if self._compatible_specs is None:
            return True
        return spec in self._compatible_specs

    def _kill(self):
        """Mock implementation that tracks the kill call."""
        self.kill_called = True


class FailingKillJobTrait(MockJobTrait):
    def _kill(self) -> None:
        raise RuntimeError("cached credentials are unavailable")

    def _cleanup_log_context(self) -> dict[str, object]:
        return {
            "job_type": type(self).__name__,
            "allocation_id": "test-allocation",
        }


class FailingCleanupContextJobTrait(FailingKillJobTrait):
    def _cleanup_log_context(self) -> dict[str, object]:
        raise RuntimeError("cleanup context is unavailable")


def test_spawn_module_uses_module_command_outside_par():
    with (
        patch.object(js, "_IN_PAR", False),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.spawn_module("lock", "key", "monarch.fake_module")

    lock_path, config_key, command = create.call_args.args
    assert lock_path == "lock"
    assert config_key == "key"
    assert command == [sys.executable, "-m", "monarch.fake_module"]
    assert create.call_args.kwargs == {"env": None, "replace": True}


def test_spawn_module_passes_transport_arg_outside_par():
    with (
        patch.object(js, "_IN_PAR", False),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.spawn_module(
            "lock",
            "key",
            "monarch.fake_module",
            runtime_transport="metatls",
        )

    lock_path, config_key, command = create.call_args.args
    assert lock_path == "lock"
    assert config_key == "key"
    assert command == [
        sys.executable,
        "-m",
        "monarch.fake_module",
        "--runtime-transport",
        "metatls",
    ]
    assert create.call_args.kwargs == {"env": None, "replace": True}


def test_spawn_module_reenters_parent_binary_inside_par():
    with (
        patch.object(js, "_IN_PAR", True),
        patch.object(sys, "argv", ["/tmp/parent.par"]),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.spawn_module("lock", "key", "monarch.fake_module")

    lock_path, config_key, command = create.call_args.args
    assert lock_path == "lock"
    assert config_key == "key"
    assert command == ["/tmp/parent.par"]
    assert create.call_args.kwargs == {
        "env": {"PAR_MAIN_OVERRIDE": "monarch.fake_module"},
        "replace": True,
    }


def test_once_daemon_reports_child_that_exits_during_startup(tmp_path) -> None:
    """An exited child is a zombie until reaped; startup must not wait out the timeout."""
    start = time.monotonic()
    with pytest.raises(RuntimeError, match="exited before the socket"):
        OnceDaemon.create(
            str(tmp_path / "guard.lock"),
            "key",
            [sys.executable, "-c", "raise SystemExit(3)"],
        )
    assert time.monotonic() - start < 10


def test_once_daemon_appends_child_output_to_log(tmp_path) -> None:
    """The child must not inherit the caller's stdout or stderr, which it would
    hold open."""
    lock_path = str(tmp_path / "guard.lock")
    log_path = daemon_log_path(lock_path)
    assert log_path == str(tmp_path / "guard.log")
    with pytest.raises(RuntimeError, match=re.escape(f"See {log_path}")):
        OnceDaemon.create(
            lock_path,
            "key",
            [
                sys.executable,
                "-c",
                "import sys; print('child stdout'); sys.exit('child startup failed')",
            ],
        )
    with open(log_path) as f:
        log = f.read()
    assert "child stdout" in log
    assert "child startup failed" in log


def test_once_daemon_get_timeout_disconnects() -> None:
    reader, writer = socket.socketpair()
    daemon = OnceDaemon("/unused", 123)
    daemon._conn = reader
    daemon._file = reader.makefile("rb")
    try:
        with pytest.raises(TimeoutError, match="did not respond"):
            daemon.get(timeout=0.01)
        assert daemon._conn is None
        assert daemon._file is None
    finally:
        writer.close()


def test_wait_for_pid_exit_reaps_exited_child() -> None:
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        # poll()/wait() would reap the child and invalidate the precondition.
        deadline = time.monotonic() + 5
        process = psutil.Process(child.pid)
        while process.status() != psutil.STATUS_ZOMBIE:
            assert time.monotonic() < deadline, "child did not exit within 5 seconds"
            time.sleep(0.01)

        start = time.monotonic()
        with patch("monarch._src.job.once_daemon.os.kill", wraps=os.kill) as kill:
            _wait_for_pid_exit(child.pid)

        assert time.monotonic() - start < 5
        assert signal.SIGKILL not in [c.args[1] for c in kill.call_args_list]
    finally:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)


def test_create_job_sidecar_spawns_job_sidecar_worker_module():
    with (
        patch.object(js, "_IN_PAR", False),
        patch.object(js, "sidecar_transport_from_runtime", return_value="metatls"),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.create_job_sidecar(
            "apply_id",
            attach_to="tcp://127.0.0.1:45678",
        )

    lock_path, config_key, command = create.call_args.args
    assert lock_path == js.job_sidecar_lock_path("apply_id")
    assert config_key == ("apply_id", "metatls", "tcp://127.0.0.1:45678")
    assert command == [
        sys.executable,
        "-m",
        "monarch._src.job._job_sidecar_worker",
        "--runtime-transport",
        "metatls",
        "--attach-to",
        "tcp://127.0.0.1:45678",
    ]
    assert create.call_args.kwargs == {
        "env": {"HYPERACTOR_PROCESS_NAME": "job_sidecar"},
        "replace": True,
    }


def test_spawn_module_adds_env_to_the_daemon_environment():
    with (
        patch.object(js, "_IN_PAR", False),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.spawn_module(
            "lock",
            "key",
            "monarch.fake_module",
            process_name="job_sidecar",
            env={"MONARCH_TLS_PEER_POLICY": "door:install"},
        )

    assert create.call_args.kwargs["env"] == {
        "HYPERACTOR_PROCESS_NAME": "job_sidecar",
        "MONARCH_TLS_PEER_POLICY": "door:install",
    }


_EXPECTATION = js.SidecarExpectation(
    {"REQUIRED": "1", "MONARCH_TLS_PEER_POLICY": "door:install"}, "metatls"
)


def _sidecar_running(key: object) -> OnceDaemon:
    return OnceDaemon("/unused.sock", 123, key)


def test_sidecar_expectation_ignores_mapping_order():
    assert js.SidecarExpectation({"B": "2", "A": "1"}, "tls") == js.SidecarExpectation(
        {"A": "1", "B": "2"}, "tls"
    )
    assert js.SidecarExpectation({"B": "2", "A": "1"}, "tls").env == (
        ("A", "1"),
        ("B", "2"),
    )


# JS-2 (job_sidecar.py)
def test_create_job_sidecar_runs_the_expectation():
    with (
        patch.dict(js._expectations, {"apply_id": _EXPECTATION}, clear=True),
        patch.object(js, "_IN_PAR", False),
        patch("monarch._src.job.once_daemon.OnceDaemon.create") as create,
    ):
        js.create_job_sidecar("apply_id", attach_to="tcp://127.0.0.1:45678")

    lock_path, config_key, command = create.call_args.args
    assert config_key == (
        "apply_id",
        "metatls",
        "tcp://127.0.0.1:45678",
        _EXPECTATION.env,
    )
    assert command[command.index("--runtime-transport") + 1] == "metatls"
    assert create.call_args.kwargs == {
        "env": {
            "HYPERACTOR_PROCESS_NAME": "job_sidecar",
            "MONARCH_TLS_PEER_POLICY": "door:install",
            "REQUIRED": "1",
        },
        "replace": False,
    }


# JS-1 (job_sidecar.py)
def test_matching_or_missing_sidecar_passes_the_expectation():
    matching = _sidecar_running(
        ("apply_id", "metatls", "tcp://gateway", _EXPECTATION.env)
    )
    with (
        patch.dict(js._expectations, {"apply_id": _EXPECTATION}, clear=True),
        patch.object(js, "create_job_sidecar") as create,
    ):
        with patch.object(js, "find_daemon", return_value=None):
            js.check_job_sidecar("apply_id")
        with patch.object(js, "find_daemon", return_value=matching):
            js.check_job_sidecar("apply_id")
            assert js.find_job_sidecar("apply_id") is matching
            assert js.get_job_sidecar("apply_id") is matching
    create.assert_not_called()


# JS-1 (job_sidecar.py)
@pytest.mark.parametrize(
    "key",
    [
        ("apply_id", "metatls", None),
        ("apply_id", "tcp", None, _EXPECTATION.env),
        ("apply_id", "metatls", None, (("MONARCH_TLS_PEER_POLICY", "other:install"),)),
    ],
)
def test_mismatched_sidecar_is_refused_and_left_running(key):
    mismatched = _sidecar_running(key)
    with (
        patch.dict(js._expectations, {"apply_id": _EXPECTATION}, clear=True),
        patch.object(js, "find_daemon", return_value=mismatched),
        patch.object(OnceDaemon, "shutdown") as shutdown,
        patch.object(OnceDaemon, "send") as send,
        patch.object(js, "create_job_sidecar") as create,
    ):
        for call in (js.check_job_sidecar, js.find_job_sidecar, js.get_job_sidecar):
            with pytest.raises(js.DaemonMismatch, match="pid 123"):
                call("apply_id")
    shutdown.assert_not_called()
    send.assert_not_called()
    create.assert_not_called()


# JS-1 (job_sidecar.py)
def test_create_refuses_a_live_daemon_with_another_key(tmp_path):
    lock_path = str(tmp_path / "sidecar.lock")
    holder = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _write_record(holder, _LockRecord(b"another config", 123, "/unused.sock"))
        with (
            patch.object(OnceDaemon, "shutdown") as shutdown,
            pytest.raises(js.DaemonMismatch, match="pid 123"),
        ):
            OnceDaemon.create(lock_path, "expected", ["true"], replace=False)
        shutdown.assert_not_called()
        assert find_daemon(lock_path) is not None, "the live daemon is untouched"
    finally:
        os.close(holder)


# JS-1 (job_sidecar.py)
def test_held_lock_with_an_unreadable_record_is_refused(tmp_path):
    lock_path = str(tmp_path / "sidecar.lock")
    holder = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.write(holder, b"partly written")
        with (
            patch.dict(js._expectations, {"apply_id": _EXPECTATION}, clear=True),
            patch.object(js, "job_sidecar_lock_path", return_value=lock_path),
        ):
            for call in (js.check_job_sidecar, js.find_job_sidecar):
                with pytest.raises(js.DaemonMismatch, match="can't be read"):
                    call("apply_id")
            assert js.find_job_sidecar("apply_id", any_config=True) is None
        with pytest.raises(js.DaemonMismatch, match="no readable config"):
            OnceDaemon.create(lock_path, "expected", ["true"], replace=False)
    finally:
        os.close(holder)


def test_without_an_expectation_sidecar_calls_are_as_today():
    other = _sidecar_running(("apply_id", "tcp", None))
    with (
        patch.dict(js._expectations, {}, clear=True),
        patch.object(js, "find_daemon", return_value=other),
    ):
        js.check_job_sidecar("apply_id")
        assert js.find_job_sidecar("apply_id") is other
        assert js.get_job_sidecar("apply_id") is other


def test_stop_job_sidecar_stops_a_mismatched_sidecar():
    """kill() is the remedy the mismatch error names, so it must still work."""
    daemon = MagicMock()
    daemon.send.return_value.get.return_value = "ok"
    with (
        patch.dict(js._expectations, {"apply_id": _EXPECTATION}, clear=True),
        patch.object(js, "find_daemon", return_value=daemon),
    ):
        js.stop_job_sidecar("apply_id")
    daemon.shutdown.assert_called_once_with()


def test_mounts_ensure_open_clears_existing_sidecar_when_empty():
    """Empty mount config should clear stale mount state on an existing sidecar."""
    guard = MagicMock()
    guard.send.return_value.get.return_value = "ok"
    with patch(
        "monarch._src.job.mount_config.find_job_sidecar", return_value=guard
    ) as find_sidecar:
        Mounts().ensure_open("apply_id", {})

    find_sidecar.assert_called_once_with("apply_id")
    request = guard.send.call_args.args[0]
    assert isinstance(request, js.ClearMountsRequest)
    guard.send.return_value.get.assert_called_once_with(
        timeout=mc._MOUNT_REQUEST_TIMEOUT_S
    )


def test_mounts_ensure_open_does_not_create_sidecar_when_empty():
    """Empty mount config should not start a sidecar just to clear no state."""
    with (
        patch(
            "monarch._src.job.mount_config.find_job_sidecar", return_value=None
        ) as find_sidecar,
        patch("monarch._src.job.mount_config.get_job_sidecar") as get_sidecar,
    ):
        Mounts().ensure_open("apply_id", {})

    find_sidecar.assert_called_once_with("apply_id")
    get_sidecar.assert_not_called()


def test_mounts_ensure_open_sends_mounts_request():
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    guard = MagicMock()
    guard.send.return_value.get.return_value = "ok"

    with patch(
        "monarch._src.job.mount_config.get_job_sidecar",
        return_value=guard,
    ) as get_sidecar:
        mounts.ensure_open("apply_id", {})

    get_sidecar.assert_called_once_with("apply_id")
    request = guard.send.call_args.args[0]
    assert isinstance(request, js.MountsRequest)
    guard.send.return_value.get.assert_called_once_with(
        timeout=mc._MOUNT_REQUEST_TIMEOUT_S
    )


def test_mounts_ensure_open_surfaces_sidecar_error():
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    guard = MagicMock()
    guard.send.return_value.get.return_value = {"error": "mount failed"}

    with (
        patch("monarch._src.job.mount_config.get_job_sidecar", return_value=guard),
        pytest.raises(RuntimeError, match="mount failed"),
    ):
        mounts.ensure_open("apply_id", {})


def test_mounts_handle_close_propagates_gather_failure():
    handle = object.__new__(MountsHandle)
    handle._active_remote = []
    gather = MagicMock()
    gather.close.side_effect = OSError("mount busy")
    handle._active_gather = [gather]

    with pytest.raises(RuntimeError, match="failed to close 1 mount"):
        handle.close()

    gather.close.assert_called_once_with(deadline=ANY)


def test_mounts_handle_closes_partial_initialization():
    opened = MagicMock()
    first = MagicMock()
    first.create.return_value = [opened]
    second = MagicMock()
    second.create.side_effect = RuntimeError("second mount failed")
    mounts = Mounts()
    mounts._remote_entries = [first, second]

    with pytest.raises(RuntimeError, match="second mount failed"):
        MountsHandle(mounts, {})

    opened.close.assert_called_once_with()


def test_mounts_handle_closes_partial_multi_mesh_entry():
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    opened = MagicMock()
    failed = MagicMock()
    failed.open.side_effect = RuntimeError("second mesh failed")

    with (
        patch.object(
            importlib.import_module("monarch.remotemount.remotemount"),
            "remotemount",
            side_effect=[opened, failed],
        ),
        pytest.raises(RuntimeError, match="second mesh failed"),
    ):
        MountsHandle(mounts, {"one": MagicMock(), "two": MagicMock()})

    opened.close.assert_called_once_with()
    failed.close.assert_called_once_with()


def test_mounts_handle_closes_partial_multi_mesh_gather_entry():
    mounts = Mounts()
    mounts.gather_mount("/remote", "/local")
    opened = MagicMock()

    with (
        patch(
            "monarch._src.gather_mount.gather_mount.gather_mount",
            side_effect=[opened, RuntimeError("second gather mount failed")],
        ),
        pytest.raises(RuntimeError, match="second gather mount failed"),
    ):
        MountsHandle(mounts, {"one": MagicMock(), "two": MagicMock()})

    opened.close.assert_called_once_with(deadline=ANY)


def test_mounts_handle_close_retries_only_failures():
    handle = object.__new__(MountsHandle)
    handle._active_remote = []
    closed = MagicMock()
    retry = MagicMock()
    retry.close.side_effect = [OSError("mount busy"), None]
    handle._active_gather = [closed, retry]

    with pytest.raises(RuntimeError, match="failed to close 1 mount"):
        handle.close()
    handle.close()

    closed.close.assert_called_once_with(deadline=ANY)
    assert retry.close.call_count == 2


def test_mounts_handle_gather_cleanup_shares_deadline():
    now = 0.0

    def unmount(*, timeout: float) -> None:
        nonlocal now
        now += min(5.0, timeout)
        raise OSError("mount busy")

    def inspect_mount(_path: str, timeout: float) -> bool:
        nonlocal now
        now += timeout
        raise RuntimeError("mount table unavailable")

    def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    mounts = []
    for path in ["/first", "/second"]:
        mount = object.__new__(GatherMount)
        mount._mounted = True
        mount._local_mount_point = path
        mount._mount_handle = MagicMock()
        mount._mount_handle.unmount.side_effect = unmount
        mounts.append(mount)
    handle = object.__new__(MountsHandle)
    handle._active_remote = []
    handle._active_gather = mounts.copy()

    with (
        patch("monarch._src.gather_mount.gather_mount.sys.platform", "darwin"),
        patch("time.monotonic", side_effect=lambda: now),
        patch("time.sleep", side_effect=sleep),
        patch(
            "monarch._src.gather_mount.gather_mount._is_mounted",
            side_effect=inspect_mount,
        ),
        pytest.raises(RuntimeError, match="failed to close 2 mount"),
    ):
        handle.close()

    assert now == _CLOSE_TIMEOUT_S
    assert now < js._MOUNT_CLEAR_TIMEOUT_S
    assert handle._active_gather == mounts
    assert all(mount._mounted for mount in mounts)
    mounts[1]._mount_handle.unmount.assert_not_called()


def test_sidecar_retains_failed_initialization_for_cleanup():
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    opened = MagicMock()
    opened.close.side_effect = [OSError("mount busy"), OSError("mount busy"), None]
    failed = MagicMock()
    failed.open.side_effect = RuntimeError("second mesh failed")
    state = js._JobSidecarState()
    request = js.MountsRequest(mounts, {"one": MagicMock(), "two": MagicMock()})

    with (
        patch.object(
            importlib.import_module("monarch.remotemount.remotemount"),
            "remotemount",
            side_effect=[opened, failed],
        ),
        pytest.raises(RuntimeError, match="second mesh failed"),
    ):
        state.handle_mounts(request)

    assert state._mounts_handle is not None
    assert state._mounts_key is None
    partial = state._mounts_handle
    reopened = [MagicMock(), MagicMock()]
    with patch.object(
        importlib.import_module("monarch.remotemount.remotemount"),
        "remotemount",
        side_effect=reopened,
    ) as create:
        with pytest.raises(RuntimeError, match="failed to close"):
            state.handle_mounts(request)
        assert state._mounts_handle is partial
        assert state._mounts_key is None
        create.assert_not_called()
        assert state.handle_mounts(request) == "ok"
    assert opened.close.call_count == 3
    failed.close.assert_called_once_with()
    assert state._mounts_handle._active_remote == reopened


def test_sidecar_reopens_original_config_after_failed_replacement():
    original = Mounts()
    original.remote_mount("/tmp/original")
    replacement = Mounts()
    replacement.remote_mount("/tmp/replacement")
    first = MagicMock()
    failed = MagicMock()
    failed.open.side_effect = RuntimeError("replacement failed")
    reopened = MagicMock()
    state = js._JobSidecarState()
    hosts = {"one": MagicMock()}

    with patch.object(
        importlib.import_module("monarch.remotemount.remotemount"),
        "remotemount",
        side_effect=[first, failed, reopened],
    ):
        assert state.handle_mounts(js.MountsRequest(original, hosts)) == "ok"
        with pytest.raises(RuntimeError, match="replacement failed"):
            state.handle_mounts(js.MountsRequest(replacement, hosts))
        assert state.handle_mounts(js.MountsRequest(original, hosts)) == "ok"

    first.close.assert_called_once_with()
    reopened.open.assert_called_once_with(False)
    assert state._mounts_handle._active_remote == [reopened]


def test_sidecar_reopens_after_partially_failed_replacement_cleanup():
    original = Mounts()
    original.remote_mount("/tmp/original")
    replacement = Mounts()
    replacement.remote_mount("/tmp/replacement")
    closed = MagicMock()
    busy = MagicMock()
    busy.close.side_effect = [OSError("mount busy"), None]
    reopened = [MagicMock(), MagicMock()]
    state = js._JobSidecarState()
    hosts = {"one": MagicMock(), "two": MagicMock()}

    with patch.object(
        importlib.import_module("monarch.remotemount.remotemount"),
        "remotemount",
        side_effect=[closed, busy, *reopened],
    ):
        assert state.handle_mounts(js.MountsRequest(original, hosts)) == "ok"
        with pytest.raises(RuntimeError, match="failed to close"):
            state.handle_mounts(js.MountsRequest(replacement, hosts))
        assert state.handle_mounts(js.MountsRequest(original, hosts)) == "ok"

    closed.close.assert_called_once_with()
    assert busy.close.call_count == 2
    assert state._mounts_handle._active_remote == reopened


def test_sidecar_reopens_after_partially_failed_clear():
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    closed = MagicMock()
    busy = MagicMock()
    busy.close.side_effect = [OSError("mount busy"), None]
    reopened = [MagicMock(), MagicMock()]
    state = js._JobSidecarState()
    request = js.MountsRequest(mounts, {"one": MagicMock(), "two": MagicMock()})

    with patch.object(
        importlib.import_module("monarch.remotemount.remotemount"),
        "remotemount",
        side_effect=[closed, busy, *reopened],
    ):
        assert state.handle_mounts(request) == "ok"
        with pytest.raises(RuntimeError, match="failed to close"):
            state.clear_mounts()
        assert state.handle_mounts(request) == "ok"

    closed.close.assert_called_once_with()
    assert busy.close.call_count == 2
    assert state._mounts_handle._active_remote == reopened


def test_remote_mount_close_preserves_workers_on_unmount_failure():
    from monarch.remotemount.remotemount import MountHandlerClient

    client = object.__new__(MountHandlerClient)
    client.mntpoint = "/tmp/mount"
    workers = MagicMock()
    procs = MagicMock()
    leader = MagicMock()
    client.fuse_actors = workers
    client.procs = procs
    client._leader = leader
    workers.unmount.call.return_value.get.side_effect = [
        [("one", ("ok", "")), ("two", ("busy", "resource busy"))],
        [("one", ("not_mounted", "")), ("two", ("ok", ""))],
    ]

    with pytest.raises(RuntimeError, match="resource busy"):
        MountHandlerClient.close._method(client)

    procs.stop.assert_not_called()
    assert client.fuse_actors is workers
    assert client.procs is procs
    assert client._leader is leader
    MountHandlerClient.close._method(client)
    procs.stop.assert_called_once_with()
    assert client.fuse_actors is None
    assert client.procs is None
    assert client._leader is None


def test_stop_job_sidecar_acknowledges_mount_cleanup_before_shutdown():
    daemon = MagicMock()
    daemon.send.return_value.get.return_value = "ok"
    with patch.object(js, "find_job_sidecar", return_value=daemon):
        js.stop_job_sidecar("apply_id")

    request = daemon.send.call_args.args[0]
    assert isinstance(request, js.ClearMountsRequest)
    daemon.send.return_value.get.assert_called_once_with(
        timeout=js._MOUNT_CLEAR_TIMEOUT_S
    )
    daemon.shutdown.assert_called_once_with()


def test_stop_job_sidecar_preserves_daemon_when_mount_cleanup_fails():
    daemon = MagicMock()
    daemon.send.return_value.get.return_value = {"error": "mount busy"}
    with (
        patch.object(js, "find_job_sidecar", return_value=daemon),
        pytest.raises(RuntimeError, match="mount busy"),
    ):
        js.stop_job_sidecar("apply_id")

    daemon.shutdown.assert_not_called()


def _dead_sidecar(tmp_path: pathlib.Path) -> OnceDaemon:
    child = subprocess.Popen(["true"])
    child.wait()
    return OnceDaemon(str(tmp_path / "cmd.sock"), child.pid)


@pytest.mark.parametrize(
    "error",
    [FileNotFoundError(), ConnectionResetError(), BrokenPipeError(), EOFError()],
)
def test_stop_job_sidecar_treats_dead_sidecar_as_stopped(tmp_path, error) -> None:
    """A sidecar killed by the same Ctrl-C as the client holds no mounts."""
    with (
        patch.object(js, "find_job_sidecar", return_value=_dead_sidecar(tmp_path)),
        patch.object(OnceDaemon, "send", side_effect=error),
    ):
        js.stop_job_sidecar("apply_id")


def test_stop_job_sidecar_raises_when_live_sidecar_is_unreachable() -> None:
    # Keep the socket path short: macOS's per-user tmp_path exceeds the
    # AF_UNIX path limit.
    tempdir = tempfile.TemporaryDirectory(prefix="monarch_sidecar_", dir="/tmp")
    daemon = OnceDaemon(os.path.join(tempdir.name, "cmd.sock"), os.getpid())
    with (
        tempdir,
        patch.object(js, "find_job_sidecar", return_value=daemon),
        patch.object(js, "_SIDECAR_EXIT_GRACE_S", 0.0),
        pytest.raises(FileNotFoundError),
    ):
        js.stop_job_sidecar("apply_id")


def test_kill_reaps_workers_when_sidecar_is_dead(tmp_path) -> None:
    job = MockJobTrait()
    job.apply()
    with patch.object(js, "find_job_sidecar", return_value=_dead_sidecar(tmp_path)):
        job.kill()

    assert job.kill_called
    assert not job.active


@pytest.mark.parametrize("reuse_handle", [False, True])
def test_stop_job_sidecar_retries_with_retained_exception(reuse_handle: bool) -> None:
    tempdir = tempfile.TemporaryDirectory(prefix="monarch_sidecar_", dir="/tmp")
    socket_path = os.path.join(tempdir.name, "cmd.sock")
    thread = threading.Thread(
        target=js._run_job_sidecar, args=(socket_path,), daemon=True
    )
    thread.start()
    _wait_for_socket(socket_path, timeout=10.0)
    daemons = [OnceDaemon(socket_path, os.getpid()) for _ in range(2)]
    if reuse_handle:
        daemons[1] = daemons[0]
    try:
        assert (
            _send_sidecar_request(
                socket_path,
                js.MountsRequest(
                    _RetryingMounts(os.path.join(tempdir.name, "failed_once")), {}
                ),
            )
            == "ok"
        )
        with (
            patch.object(js, "find_job_sidecar", side_effect=daemons),
            patch.object(js, "_MOUNT_CLEAR_TIMEOUT_S", 1.0),
            patch("monarch._src.job.once_daemon._wait_for_pid_exit"),
        ):
            with pytest.raises(RuntimeError, match="mount busy") as failure:
                js.stop_job_sidecar("apply_id")
            js.stop_job_sidecar("apply_id")
            assert "mount busy" in str(failure.value)
        thread.join(timeout=10.0)
        assert not thread.is_alive(), "job sidecar did not exit on retry"
    finally:
        for daemon in daemons:
            daemon._disconnect()
        if thread.is_alive():
            with contextlib.suppress(
                BrokenPipeError, ConnectionRefusedError, FileNotFoundError
            ):
                _send_sidecar_shutdown(socket_path)
        thread.join(timeout=10.0)
        tempdir.cleanup()


def test_job_sidecar_worker_passes_startup_args_to_server():
    with (
        patch.object(
            sys,
            "argv",
            [
                "worker",
                "--runtime-transport",
                "metatls",
                "--attach-to",
                "tcp://127.0.0.1:45678",
                "/tmp/socket",
                "123",
            ],
        ),
        patch("monarch._src.job.job_sidecar._run_job_sidecar") as run_sidecar,
    ):
        js_worker.main()

    run_sidecar.assert_called_once_with(
        "/tmp/socket",
        runtime_transport="metatls",
        attach_to="tcp://127.0.0.1:45678",
    )


def test_run_job_sidecar_attaches_gateway_once_before_serving():
    server = MagicMock()
    server.accept.side_effect = OSError
    with (
        patch("signal.signal"),
        patch.object(js, "attach") as attach,
        patch.object(js.socket, "socket", return_value=server),
    ):
        js._run_job_sidecar(
            "/tmp/socket",
            attach_to="tcp://127.0.0.1:45678",
        )

    attach.assert_called_once_with("tcp://127.0.0.1:45678")
    server.bind.assert_called_once_with("/tmp/socket")


def test_mount_entries_carry_whether_the_sidecar_can_dial_the_workers():
    """The job answers "can the sidecar reach the workers directly?", because it is the
    only thing that knows its scheduler -- the sidecar does not re-derive it.

    It is stamped onto the entries, which is what already crosses to the sidecar inside
    the request and what already constructs the mount, so nothing in between needs to
    carry it. It has to survive that trip: a value that did not travel would silently
    leave the broadcast chain dialing a head it cannot reach.
    """
    for via_gateway in (False, True):
        mounts = Mounts()
        mounts.remote_mount("/tmp/source")
        guard = MagicMock()
        guard.send.return_value.get.return_value = "ok"

        with patch("monarch._src.job.mount_config.get_job_sidecar", return_value=guard):
            mounts.ensure_open("apply_id", {}, via_gateway)

        request = guard.send.call_args.args[0]
        # @lint-ignore PYTHONPICKLEISBAD
        delivered = pickle.loads(pickle.dumps(request))
        assert [e.via_gateway for e in delivered.mounts._remote_entries] == [
            via_gateway
        ]


def test_gateway_answer_comes_from_the_job_that_materializes_the_meshes():
    """One source for the answer, because two can disagree.

    The sidecar is started through the gateway based on the job that materializes the host
    meshes, and for a cached job that is a deserialized copy rather than the object the
    caller holds. Resolving the answer separately for the mounts risked a sidecar behind a
    gateway whose mounts still try to dial -- so it is resolved once and passed down.
    """
    seen = []

    class Probe(jc.JobComponent):
        def connect(self, job, host_meshes, via_gateway=False):
            seen.append(via_gateway)
            return host_meshes

    for answer in (False, True):
        seen.clear()
        components = jc.JobComponents()
        components.admin = Probe()
        components.connect(MagicMock(), {}, answer)
        assert seen == [answer]


def test_mount_entries_default_to_dialable():
    """Absent means "can dial directly" -- the in-cluster case, and the right answer for
    anyone driving ``Mounts`` without a scheduler gateway."""
    mounts = Mounts()
    mounts.remote_mount("/tmp/source")
    assert mounts._remote_entries[0].via_gateway is False


def test_run_job_sidecar_manages_mount_lifecycle():
    """Mount requests open once, refresh unchanged config, replace drift, and
    clear stale state."""
    with tempfile.TemporaryDirectory(prefix="monarch_sidecar_", dir="/tmp") as tempdir:
        socket_path = os.path.join(tempdir, "cmd.sock")
        log_path = os.path.join(tempdir, "events.log")
        thread = threading.Thread(
            target=js._run_job_sidecar,
            args=(socket_path,),
            daemon=True,
        )

        with patch("signal.signal"):
            thread.start()
            _wait_for_socket(socket_path, timeout=10.0)

        try:
            host_meshes = {"job": "mesh"}
            assert (
                _send_sidecar_request(
                    socket_path,
                    js.MountsRequest(_RecordingMounts("one", log_path), host_meshes),
                )
                == "ok"
            )
            assert (
                _send_sidecar_request(
                    socket_path,
                    js.MountsRequest(_RecordingMounts("one", log_path), host_meshes),
                )
                == "ok"
            )
            assert (
                _send_sidecar_request(
                    socket_path,
                    js.MountsRequest(_RecordingMounts("two", log_path), host_meshes),
                )
                == "ok"
            )
            assert _send_sidecar_request(socket_path, js.ClearMountsRequest()) == "ok"
            assert _send_sidecar_request(socket_path, js.ClearMountsRequest()) == "ok"
        finally:
            try:
                _send_sidecar_shutdown(socket_path)
            except OSError:
                pass
            thread.join(timeout=10.0)

        assert not thread.is_alive(), "job sidecar did not exit on shutdown"
        with open(log_path) as f:
            assert f.read().splitlines() == [
                "open:one:job",
                "refresh:one",
                "close:one",
                "open:two:job",
                "close:two",
            ]


def test_run_job_sidecar_returns_mount_errors():
    with tempfile.TemporaryDirectory(prefix="monarch_sidecar_", dir="/tmp") as tempdir:
        socket_path = os.path.join(tempdir, "cmd.sock")
        thread = threading.Thread(
            target=js._run_job_sidecar,
            args=(socket_path,),
            daemon=True,
        )
        with patch("signal.signal"):
            thread.start()
            _wait_for_socket(socket_path, timeout=10.0)

        try:
            response = _send_sidecar_request(
                socket_path,
                js.MountsRequest(_FailingMounts(), {}),
            )
            assert isinstance(response, dict)
            assert "mount open failed" in response["error"]
        finally:
            _send_sidecar_shutdown(socket_path)
            thread.join(timeout=10.0)

        assert not thread.is_alive(), "job sidecar did not exit on shutdown"


def test_run_job_sidecar_retries_failed_mount_cleanup():
    with tempfile.TemporaryDirectory(prefix="monarch_sidecar_", dir="/tmp") as tempdir:
        socket_path = os.path.join(tempdir, "cmd.sock")
        marker_path = os.path.join(tempdir, "failed_once")
        thread = threading.Thread(
            target=js._run_job_sidecar,
            args=(socket_path,),
            daemon=True,
        )
        with patch("signal.signal"):
            thread.start()
            _wait_for_socket(socket_path, timeout=10.0)

        try:
            assert (
                _send_sidecar_request(
                    socket_path,
                    js.MountsRequest(_RetryingMounts(marker_path), {}),
                )
                == "ok"
            )
            first = _send_sidecar_request(socket_path, js.ClearMountsRequest())
            assert isinstance(first, dict)
            assert "mount busy" in first["error"]
            assert thread.is_alive()
            assert _send_sidecar_request(socket_path, js.ClearMountsRequest()) == "ok"
        finally:
            _send_sidecar_shutdown(socket_path)
            thread.join(timeout=10.0)

        assert not thread.is_alive(), "job sidecar did not exit on shutdown"


def test_apply():
    """Test applying a job."""
    job = MockJobTrait()

    # Initial state - create_called should be False
    assert not job.create_called

    # Apply the job
    job.apply()

    # After apply(), create_called should be True
    assert job.create_called

    # Applying again shouldn't call _create again
    job.create_called = False
    job.apply()
    assert not job.create_called


def test_state_after_apply():
    """Test getting state from an already applied job."""
    job = MockJobTrait(host_names=["trainers", "dataloaders"])

    # Apply the job first
    job.apply()

    # Get the state
    state = job.state()

    # Check that the state has the expected host meshes
    assert hasattr(state, "trainers")
    assert hasattr(state, "dataloaders")


def test_state_from_cache():
    """Test loading job state from a compatible cached job."""
    # Create a job that will be saved to the cache
    original_job = MockJobTrait(host_names=["trainers", "evaluators"])
    original_job.apply()

    # Create a temp file for caching
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name

    try:
        # Save the original job to the cache
        original_job.dump(cache_path)

        # Create a new job that should use the cached job
        new_job = MockJobTrait()

        # Get state using the cache
        state = new_job.state(cached_path=cache_path)

        # Check that state has the host meshes from the cached job
        assert hasattr(state, "trainers")
        assert hasattr(state, "evaluators")

        # Since we used the cached job, _create should not have been called
        assert not new_job.create_called

    finally:
        # Clean up the temp file
        if os.path.exists(cache_path):
            os.unlink(cache_path)


def test_incompatible_cache():
    """Test behavior when cache contains an incompatible job."""
    # Create a job that will be saved to the cache
    # This job is compatible with nothing (empty compatible_specs list)
    cached_job = MockJobTrait(compatible_specs=[])
    cached_job.apply()

    # Create a temp file for caching
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name

    try:
        # Save the cached job
        cached_job.dump(cache_path)

        # Create a new job that should NOT use the cached job
        new_job = MockJobTrait(host_names=["workers"])

        # Get state using the cache - this should not use the cached job
        state = new_job.state(cached_path=cache_path)

        # The new job should have been applied
        assert new_job.create_called

        # State should have the host meshes from the new job, not the cached one
        assert hasattr(state, "workers")

        # Try accessing the attributes - they shouldn't exist
        try:
            state.trainers
            raise AssertionError("state should not have trainers attribute")
        except (KeyError, AttributeError):
            pass

        try:
            state.evaluators
            raise AssertionError("state should not have evaluators attribute")
        except (KeyError, AttributeError):
            pass

    finally:
        # Clean up the temp file
        if os.path.exists(cache_path):
            os.unlink(cache_path)


def test_incompatible_cache_stops_stale_sidecar(tmp_path):
    cached_job = MockJobTrait(compatible_specs=[])
    cached_job.apply()
    stale_apply_id = cached_job.apply_id
    cache_path = str(tmp_path / "job.pkl")
    cached_job.dump(cache_path)

    new_job = MockJobTrait()
    with patch("monarch._src.job.job.stop_job_sidecar") as stop_sidecar:
        new_job.state(cached_path=cache_path)

    stop_sidecar.assert_called_once_with(stale_apply_id)
    assert new_job.apply_id != stale_apply_id


@pytest.mark.parametrize("worker_teardown_fails", [False, True])
def test_incompatible_cache_kills_workers_when_sidecar_shutdown_fails(
    tmp_path, worker_teardown_fails
):
    cached_job = MockJobTrait(compatible_specs=[])
    cached_job.apply()
    stale_apply_id = cached_job.apply_id
    cache_path = str(tmp_path / "job.pkl")
    cached_job.dump(cache_path)

    new_job = MockJobTrait(host_names=["workers"])
    with (
        patch(
            "monarch._src.job.job.stop_job_sidecar",
            side_effect=RuntimeError("sidecar shutdown failed"),
        ) as stop_sidecar,
        patch.object(
            MockJobTrait,
            "_kill",
            autospec=True,
            side_effect=RuntimeError("worker teardown failed")
            if worker_teardown_fails
            else None,
        ) as kill,
        patch("monarch._src.job.job.logger.warning") as warning,
    ):
        state = new_job.state(cached_path=cache_path)

    stop_sidecar.assert_called_once_with(stale_apply_id)
    kill.assert_called_once()
    assert kill.call_args.args[0].apply_id == stale_apply_id
    assert new_job.create_called
    assert hasattr(state, "workers")
    assert new_job.apply_id != stale_apply_id
    assert job_load(cache_path).apply_id == new_job.apply_id
    assert warning.call_count == 1 + worker_teardown_fails
    assert warning.call_args_list[0].kwargs.get("exc_info") is True


def test_incompatible_cache_is_replaced_when_teardown_fails():
    cached_job = FailingKillJobTrait(compatible_specs=[])
    cached_job.apply()

    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name

    try:
        cached_job.dump(cache_path)
        new_job = MockJobTrait(host_names=["workers"])

        with patch("monarch._src.job.job.logger.warning") as warning:
            state = new_job.state(cached_path=cache_path)

        assert new_job.create_called
        assert hasattr(state, "workers")
        warning.assert_called_once()
        assert warning.call_args.args[1] == {
            "job_type": "FailingKillJobTrait",
            "allocation_id": "test-allocation",
        }
        assert warning.call_args.kwargs == {"exc_info": True}
        assert isinstance(job_load(cache_path), MockJobTrait)
        assert not isinstance(job_load(cache_path), FailingKillJobTrait)
    finally:
        if os.path.exists(cache_path):
            os.unlink(cache_path)


def test_incompatible_cache_is_replaced_when_cleanup_context_fails():
    cached_job = FailingCleanupContextJobTrait(compatible_specs=[])
    cached_job.apply()

    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name

    try:
        cached_job.dump(cache_path)
        new_job = MockJobTrait(host_names=["workers"])

        with patch("monarch._src.job.job.logger.warning") as warning:
            state = new_job.state(cached_path=cache_path)

        assert new_job.create_called
        assert hasattr(state, "workers")
        assert warning.call_count == 2
        assert warning.call_args_list[1].args[1] == {
            "job_type": "FailingCleanupContextJobTrait",
        }
        assert isinstance(job_load(cache_path), MockJobTrait)
        assert not isinstance(job_load(cache_path), FailingCleanupContextJobTrait)
    finally:
        if os.path.exists(cache_path):
            os.unlink(cache_path)


_hook_calls: list[tuple[str, ...]] = []


class HookRecordingJob(MockJobTrait):
    """Records each lifecycle hook as (hook, receiver tag, argument tag)."""

    def __init__(self, tag: str, **kwargs) -> None:
        super().__init__(**kwargs)
        self.tag = tag

    def _before_launch(self) -> None:
        _hook_calls.append(("launch", self.tag))

    def _before_replacing_cached(self, cached: JobTrait) -> None:
        _hook_calls.append(("replace", self.tag, cast(HookRecordingJob, cached).tag))

    def _before_attach(self, spec: JobTrait) -> None:
        _hook_calls.append(("attach", self.tag, cast(HookRecordingJob, spec).tag))


class _BeforeConnectProbe(JobComponent):
    def before_connect(self, job: JobTrait) -> None:
        _hook_calls.append(("before_connect",))


def _recording_spec(tag: str = "spec", **kwargs) -> HookRecordingJob:
    job = HookRecordingJob(tag, **kwargs)
    job._components = JobComponents(cast(MountComponent, _BeforeConnectProbe()))
    return job


# JL-1, JL-3 (job.py)
def test_attach_hook_runs_first_on_running_and_fresh_jobs():
    _hook_calls.clear()
    fresh = _recording_spec()
    fresh.state(cached_path=None)
    assert _hook_calls == [
        ("launch", "spec"),
        ("attach", "spec", "spec"),
        ("before_connect",),
    ]

    _hook_calls.clear()
    fresh.state(cached_path=None)
    assert _hook_calls == [("attach", "spec", "spec"), ("before_connect",)]


# JL-3 (job.py)
def test_attach_hook_runs_on_the_cached_job(tmp_path):
    cache_path = str(tmp_path / "job.pkl")
    cached = HookRecordingJob("cached")
    cached.apply()
    cached.dump(cache_path)

    _hook_calls.clear()
    _recording_spec().state(cached_path=cache_path)
    assert _hook_calls == [("attach", "cached", "spec"), ("before_connect",)]


# JL-3 (job.py)
def test_attach_hook_runs_on_the_job_a_cached_batch_job_wraps(tmp_path, monkeypatch):
    cache_path = str(tmp_path / "job.pkl")
    BatchJob(HookRecordingJob("wrapped")).dump(cache_path)
    monkeypatch.setenv("MONARCH_BATCH_JOB", "1")
    monkeypatch.setattr("atexit.register", lambda _: None)

    _hook_calls.clear()
    spec = _recording_spec()
    spec.state(cached_path=cache_path)
    assert _hook_calls == [("attach", "wrapped", "spec"), ("before_connect",)]
    assert spec.apply_id == job_load(cache_path).apply_id


class _RefusingLaunch(MockJobTrait):
    def _before_launch(self) -> None:
        raise RuntimeError("launch refused")


# JL-1 (job.py)
def test_refused_launch_schedules_and_caches_nothing(tmp_path):
    cache_path = str(tmp_path / "job.pkl")
    job = _RefusingLaunch()
    with pytest.raises(RuntimeError, match="launch refused"):
        job.state(cached_path=cache_path)
    assert not job.create_called
    assert not job.active
    assert not os.path.exists(cache_path)


# JL-1 (job.py)
def test_apply_alone_skips_the_launch_hook():
    job = _RefusingLaunch()
    job.apply()
    assert job.create_called


class _RefusingReplacement(MockJobTrait):
    def _before_replacing_cached(self, cached: JobTrait) -> None:
        raise RuntimeError("replacement refused")


# JL-2 (job.py)
def test_refused_replacement_leaves_the_cached_job_alone(tmp_path):
    cache_path = str(tmp_path / "job.pkl")
    cached = MockJobTrait(compatible_specs=[])
    cached.apply()
    cached.dump(cache_path)

    spec = _RefusingReplacement()
    with (
        patch("monarch._src.job.job.stop_job_sidecar") as stop_sidecar,
        patch.object(MockJobTrait, "_kill", autospec=True) as kill,
        pytest.raises(RuntimeError, match="replacement refused"),
    ):
        spec.state(cached_path=cache_path)
    stop_sidecar.assert_not_called()
    kill.assert_not_called()
    assert job_load(cache_path).apply_id == cached.apply_id
    assert not spec.create_called


# JL-2 (job.py)
def test_replacement_hook_runs_before_the_teardown(tmp_path):
    cache_path = str(tmp_path / "job.pkl")
    cached = HookRecordingJob("cached", compatible_specs=[])
    cached.apply()
    cached.dump(cache_path)

    _hook_calls.clear()
    with patch(
        "monarch._src.job.job.stop_job_sidecar",
        side_effect=lambda _: _hook_calls.append(("stop_sidecar",)),
    ):
        _recording_spec().state(cached_path=cache_path)
    assert _hook_calls[:2] == [("replace", "spec", "cached"), ("stop_sidecar",)]


def test_state_no_cache():
    """Test getting state when no cache path is provided."""
    job = MockJobTrait()

    # Get state without providing a cache path
    state = job.state(cached_path=None)

    # The job should have been applied
    assert job.create_called

    # State should have the default host mesh
    assert hasattr(state, "default")


def test_dump_load():
    """Test saving a job to a file and loading it back."""
    # Create and apply a job
    original_job = MockJobTrait(host_names=["gpu_nodes"])
    original_job.apply()

    # Create a temp file for saving the job
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        job_path = tmp.name

    try:
        # Save the job to a file
        original_job.dump(job_path)

        # Load the job directly from the file
        loaded_job = job_load(job_path)

        # Get state from the loaded job
        state = loaded_job.state()

        # Check that the state has the expected host mesh
        assert hasattr(state, "gpu_nodes")

    finally:
        # Clean up the temp file
        if os.path.exists(job_path):
            os.unlink(job_path)


def test_dumps_loads():
    """Test serializing and deserializing a job using dumps/loads."""
    original_job = MockJobTrait(host_names=["trainers", "parameter_servers"])
    original_job.apply()

    # Serialize the job to bytes
    serialized = original_job.dumps()

    # Deserialize the job
    loaded_job = job_loads(serialized)

    # Get state from the loaded job
    state = loaded_job.state()

    # Check that the state has the expected host meshes
    assert hasattr(state, "trainers")
    assert hasattr(state, "parameter_servers")


def test_cache_write():
    """Test that job is written to cache when state is called with a cache path."""
    job = MockJobTrait()

    # Create a temp file for caching
    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name
        # Delete it so we can check if it gets created
        os.unlink(cache_path)

    try:
        # Get state with a cache path - this should apply the job and write to cache
        job.state(cached_path=cache_path)

        # Check that the cache file was created
        assert os.path.exists(cache_path)

        # Load the job from the cache
        cached_job = job_load(cache_path)

        # Get state from the loaded job
        cached_state = cached_job.state()

        # Check that it has the expected host mesh
        assert hasattr(cached_state, "default")

    finally:
        # Clean up the temp file
        if os.path.exists(cache_path):
            os.unlink(cache_path)


def test_kill():
    """Test the kill method."""
    job = MockJobTrait()
    job.apply()
    apply_id = job.apply_id
    assert apply_id is not None
    # Kill shouldn't have been called yet
    assert not job.kill_called

    with patch("monarch._src.job.job.stop_job_sidecar") as stop_sidecar:
        job.kill()

    # kill_called should now be True
    assert job.kill_called
    stop_sidecar.assert_called_once_with(apply_id)


def test_kill_preserves_running_state_when_mount_cleanup_fails():
    job = MockJobTrait()
    job.apply()
    apply_id = job.apply_id
    assert apply_id is not None

    with (
        patch(
            "monarch._src.job.job.stop_job_sidecar",
            side_effect=RuntimeError("mount busy"),
        ),
        patch.object(job._components, "reset_runtime") as reset_runtime,
        pytest.raises(RuntimeError, match="mount busy"),
    ):
        job.kill()

    assert job.active
    assert not job.kill_called
    reset_runtime.assert_not_called()

    with (
        patch("monarch._src.job.job.stop_job_sidecar") as stop_sidecar,
        patch.object(job._components, "reset_runtime") as reset_runtime,
    ):
        job.kill()

    stop_sidecar.assert_called_once_with(apply_id)
    assert job.kill_called
    assert not job.active
    reset_runtime.assert_called_once_with()


def test_process_job_kill_reaps_worker_session():
    """_kill reaps the worker's whole session, including procs the worker spawns
    into their own process groups -- which killpg of the worker alone orphans."""
    if not os.path.isdir("/proc"):
        pytest.skip("session reap requires /proc")

    def session_members(sid):
        alive = []
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            pid = int(entry)
            try:
                if os.getsid(pid) != sid:
                    continue
                with open(f"/proc/{pid}/stat") as stat:
                    state = stat.read().rsplit(")", 1)[1].split()[0]
            except OSError:
                continue
            if state not in ("Z", "X", "x"):
                alive.append(pid)
        return alive

    # A worker mimicking ProcessJob's: its own session (start_new_session=True)
    # with children in their own process groups, all ignoring SIGTERM so _kill
    # must escalate to SIGKILL to reap them.
    worker_src = (
        "import os, signal, time\n"
        "for _ in range(3):\n"
        "    if os.fork() == 0:\n"
        "        os.setpgid(0, 0)\n"
        "        signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "        while True: time.sleep(0.5)\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "while True: time.sleep(0.5)\n"
    )
    proc = subprocess.Popen([sys.executable, "-c", worker_src], start_new_session=True)
    worker = proc.pid
    tmpdir = None

    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and len(session_members(worker)) < 4:
            time.sleep(0.05)
        assert len(session_members(worker)) == 4  # worker + 3 children

        tmpdir = tempfile.mkdtemp(prefix="test_process_job_kill_")
        job = ProcessJob({"hosts": 1})
        job._host_to_pid = {"h_0": ProcessState(worker, f"ipc://{tmpdir}/h_0")}
        job._tmpdir = tmpdir

        job._kill()

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and session_members(worker):
            time.sleep(0.05)
        assert session_members(worker) == []
        assert not os.path.isdir(tmpdir)
    finally:
        for pid in session_members(worker):
            with contextlib.suppress(OSError):
                os.kill(pid, signal.SIGKILL)
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            proc.wait(timeout=2)
        if tmpdir is not None:
            shutil.rmtree(tmpdir, ignore_errors=True)


def test_state_query_engine_none_without_telemetry():
    """Test that query_engine is None when no telemetry is configured."""
    job = MockJobTrait()
    state = job.state(cached_path=None)
    assert state.query_engine is None
    assert state.telemetry_url is None


def test_state_query_client_set_with_telemetry():
    """Test that telemetry configures the sidecar and mesh admin."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert state.query_engine is None
    assert state.query_engine_client is m.query_engine_client_cls.return_value
    assert state.telemetry_url == "http://sidecar"
    assert state.admin_url == "http://localhost:1729"
    _, kwargs = m.ensure_admin.call_args
    assert kwargs["admin_addr"] == get_global_config()["mesh_admin_addr"]
    assert kwargs["client_host"] is m.client_host.return_value
    assert kwargs["telemetry_url"] == "http://sidecar"
    assert kwargs["snapshot_interval_secs"] == 30.0


def test_telemetry_query_client_uses_only_existing_telemetry():
    job = MockJobTrait().enable_telemetry(TelemetryConfig())
    job.apply()

    with _patched_sidecar() as m:
        client = job.telemetry_query_client()

    assert client is m.query_engine_client_cls.return_value
    m.telemetry_info.assert_called_once_with(job.apply_id)
    m.ensure_open.assert_not_called()
    m.install_sink.assert_not_called()
    m.ensure_admin.assert_not_called()


def test_telemetry_query_client_reports_unhealthy_job():
    job = MockJobTrait(compatible_specs=[]).enable_telemetry(TelemetryConfig())
    job.apply()

    with pytest.raises(RuntimeError, match="no longer running or healthy"):
        job.telemetry_query_client()


def test_telemetry_query_client_reports_missing_telemetry():
    job = MockJobTrait()
    job.apply()

    with pytest.raises(RuntimeError, match="no distributed telemetry configured"):
        job.telemetry_query_client()


def test_telemetry_query_client_reports_unavailable_telemetry():
    job = MockJobTrait().enable_telemetry(TelemetryConfig())
    job.apply()

    with _patched_sidecar() as m:
        m.telemetry_info.side_effect = RuntimeError("sidecar stopped")
        with pytest.raises(RuntimeError, match="could not connect.*sidecar stopped"):
            job.telemetry_query_client()


@pytest.mark.parametrize("batch", [False, True])
def test_non_cacheable_local_job_can_query_existing_telemetry(batch):
    job = LocalJob().enable_telemetry(TelemetryConfig())
    job.apply()
    assert not job.can_run(job)
    if batch:
        job = BatchJob(job)
    with _patched_sidecar() as m:
        assert job.telemetry_query_client() is m.query_engine_client_cls.return_value
        m.ensure_open.assert_not_called()
        m.ensure_admin.assert_not_called()


def test_telemetry_query_client_preserves_invalid_apply_id_error():
    job = MockJobTrait().enable_telemetry(TelemetryConfig())
    job.apply()
    job._apply_id = None
    with pytest.raises(RuntimeError, match="no apply id") as error:
        job.telemetry_query_client()
    assert "sidecar may have stopped" not in str(error.value)


def test_component_configuration_after_apply_adds_telemetry():
    with _patched_sidecar() as m:
        job = MockJobTrait()
        job.apply()
        components = job._components
        assert components is not None
        assert components.telemetry is None

        job.enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert job._components is components
    assert components.telemetry is not None
    assert state.query_engine is None
    assert state.query_engine_client is m.query_engine_client_cls.return_value
    assert state.telemetry_url == "http://sidecar"


def test_mount_configuration_after_apply_reuses_mount_component_on_connect():
    job = MockJobTrait()
    job.apply()
    components = job._components
    assert components is not None
    mount_component = components.mounts

    job.remote_mount("/source", python_exe=None)
    job.gather_mount("/worker/path", "/local/path")
    with patch("monarch._src.job.mount_config.Mounts.ensure_open") as ensure_open:
        job.state(cached_path=None)

    assert job._components is components
    assert components.mounts is mount_component
    ensure_open.assert_called_once()


def test_telemetry_config_change_restarts_telemetry_runtime():
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig(retention_secs=1))
        job.state(cached_path=None)
        components = job._components
        assert components is not None
        mount_component = components.mounts
        telemetry_component = components.telemetry
        assert telemetry_component is not None

        job.enable_telemetry(TelemetryConfig(retention_secs=2))
        job.state(cached_path=None)

    assert job._components is components
    assert components.mounts is mount_component
    assert components.telemetry is telemetry_component
    assert m.query_engine_client_cls.call_count == 2


def test_cached_running_job_uses_current_component_configuration():
    cached_job = MockJobTrait(host_names=["cached"]).enable_telemetry(TelemetryConfig())
    cached_job.apply()

    with tempfile.NamedTemporaryFile(delete=False) as tmp:
        cache_path = tmp.name

    try:
        cached_job.dump(cache_path)

        with _patched_sidecar() as m:
            new_job = MockJobTrait(host_names=["new"]).enable_telemetry(
                TelemetryConfig(retention_secs=2)
            )
            state = new_job.state(cached_path=cache_path)

        assert not new_job.create_called
        assert state.cached.name == "cached"
        assert state.query_engine is None
        assert state.query_engine_client is m.query_engine_client_cls.return_value
        m.telemetry_cls.assert_any_call(TelemetryConfig(retention_secs=2))
    finally:
        if os.path.exists(cache_path):
            os.unlink(cache_path)


def test_unpickled_running_job_accepts_component_configuration():
    original_job = MockJobTrait()
    original_job.apply()
    loaded_job = job_loads(original_job.dumps())

    with _patched_sidecar() as m:
        loaded_job.enable_telemetry(TelemetryConfig())
        state = loaded_job.state(cached_path=None)

    assert state.query_engine is None
    assert state.query_engine_client is m.query_engine_client_cls.return_value
    assert state.telemetry_url == "http://sidecar"


def test_lifecycle_component_hooks_use_job_context():
    class FinalHost:
        name = "final"

    class ProbeComponent(JobComponent):
        def __init__(self):
            self.jobs = []
            self.events = []

        def before_connect(self, job: JobTrait) -> None:
            self.jobs.append(job)
            self.events.append(
                (
                    "before_connect",
                    job.apply_id is not None,
                    job._running is job,
                )
            )

        def connect(
            self,
            job: JobTrait,
            host_meshes: Dict[str, HostMesh],
            via_gateway: bool = False,
        ) -> Dict[str, HostMesh]:
            self.jobs.append(job)
            self.events.append(
                (
                    "connect",
                    job.apply_id is not None,
                    job._running is job,
                    tuple(sorted(host_meshes)),
                )
            )
            return {"final": cast(HostMesh, FinalHost())}

        def state(self, job: JobTrait, job_state: JobState) -> None:
            self.jobs.append(job)
            self.events.append(
                (
                    "state",
                    job.apply_id is not None,
                    job._running is job,
                    tuple(sorted(job_state._hosts)),
                    job_state.final is job_state._hosts["final"],
                )
            )

        def reset_runtime(self) -> None:
            self.events.append(("reset_runtime",))

    probe = ProbeComponent()
    job = MockJobTrait(host_names=("raw",))
    job._components = JobComponents(cast(MountComponent, probe))
    state = job.state(cached_path=None)

    assert state.final.name == "final"
    assert all(seen_job is job for seen_job in probe.jobs)
    assert probe.events == [
        ("before_connect", True, True),
        ("connect", True, True, ("raw",)),
        ("state", True, True, ("final",), True),
    ]

    state = job.state(cached_path=None)

    assert state.final.name == "final"
    assert probe.events == [
        ("before_connect", True, True),
        ("connect", True, True, ("raw",)),
        ("state", True, True, ("final",), True),
        ("before_connect", True, True),
        ("connect", True, True, ("raw",)),
        ("state", True, True, ("final",), True),
    ]

    with patch("monarch._src.job.job.stop_job_sidecar"):
        job.kill()

    assert probe.events[-1] == ("reset_runtime",)


def test_batch_job_runs_component_lifecycle_on_wrapped_job():
    class ProbeComponent(JobComponent):
        def __init__(self):
            self.jobs = []
            self.events = []

        def before_connect(self, job: JobTrait) -> None:
            self.jobs.append(job)
            self.events.append("before_connect")

        def connect(
            self,
            job: JobTrait,
            host_meshes: Dict[str, HostMesh],
            via_gateway: bool = False,
        ) -> Dict[str, HostMesh]:
            self.jobs.append(job)
            self.events.append("connect")
            return host_meshes

        def state(self, job: JobTrait, job_state: JobState) -> None:
            self.jobs.append(job)
            self.events.append("state")

    probe = ProbeComponent()
    job = MockJobTrait(host_names=("raw",))
    job._components = JobComponents(cast(MountComponent, probe))
    batch = BatchJob(job)

    state = batch.state(cached_path=None)

    assert state.raw.name == "raw"
    assert all(seen_job is batch for seen_job in probe.jobs)
    assert batch.apply_id is not None
    assert probe.events == ["before_connect", "connect", "state"]


def test_lifecycle_component_runtime_reset_on_job_teardown():
    """Job teardown resets component runtime while preserving config."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        job.state(cached_path=None)
        components = job._components
        apply_id = job.apply_id

        job.state(cached_path=None)
        assert job._components is components
        assert m.query_engine_client_cls.call_count == 1

        with patch("monarch._src.job.job.stop_job_sidecar") as stop_sidecar:
            job.kill()

    stop_sidecar.assert_called_once_with(apply_id)
    assert job._components is components

    with _patched_sidecar() as m:
        job.state(cached_path=None)
    assert job._components is components
    assert m.query_engine_client_cls.call_count == 1


def test_telemetry_dropped_on_pickle():
    """Test that query client is dropped during pickling and restored after."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        job.state(cached_path=None)
        assert m.query_engine_client_cls.call_count == 1

    # Serialize and deserialize — live handles should be dropped
    loaded_job = job_loads(job.dumps())
    assert loaded_job._components.telemetry is not None

    # Getting state again should re-initialize telemetry
    with _patched_sidecar() as m:
        state = loaded_job.state(cached_path=None)
    assert m.query_engine_client_cls.call_count == 1
    assert state.query_engine_client is not None


def test_state_admin_url_none_without_mesh_admin():
    """Test that admin_url is None when no mesh admin is configured."""
    job = MockJobTrait()
    state = job.state(cached_path=None)
    assert state.admin_url is None


def test_state_admin_url_set_with_telemetry():
    """Test that admin_url is available on the first state() call."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    m.ensure_admin.assert_called_once()
    assert state.admin_url == "http://localhost:1729"


def test_mesh_admin_url_comes_from_sidecar_on_every_state():
    """Each state() asks the sidecar, which starts the admin once."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        job.state(cached_path=None)
        loaded_job = job_loads(job.dumps())
        state = loaded_job.state(cached_path=None)

    assert m.ensure_admin.call_count == 2
    assert {c.args[0] for c in m.ensure_admin.call_args_list} == {job.apply_id}
    assert state.admin_url == "http://localhost:1729"


def test_mesh_admin_url_printed_once(capsys):
    with _patched_sidecar():
        job = MockJobTrait().enable_admin()
        job.state(cached_path=None)
        job.state(cached_path=None)

    captured = capsys.readouterr()
    assert captured.err.count("Mesh admin: http://localhost:1729\n") == 1
    assert "Mesh admin" not in captured.out


def test_mesh_admin_start_failure_fails_state():
    with _patched_sidecar() as m:
        m.ensure_admin.side_effect = RuntimeError("cannot bind [::]:1729")
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        with pytest.raises(RuntimeError, match="cannot bind"):
            job.state(cached_path=None)


def test_mesh_admin_receives_custom_addr():
    """Test that MeshAdminConfig.admin_addr is forwarded to the sidecar."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(
            TelemetryConfig(),
            mesh_admin_config=MeshAdminConfig(admin_addr="myhost:9999"),
        )
        job.state(cached_path=None)

    _, kwargs = m.ensure_admin.call_args
    assert kwargs.get("admin_addr") == "myhost:9999"


def test_mesh_admin_uses_client_config_addr():
    with _patched_sidecar() as m, configured(mesh_admin_addr="[::]:0"):
        MockJobTrait().enable_admin().state(cached_path=None)

    assert m.ensure_admin.call_args.kwargs["admin_addr"] == "[::]:0"


def test_enable_admin_remains_independent_of_telemetry():
    config = MeshAdminConfig(admin_addr="myhost:9999")
    job = MockJobTrait()

    result = job.enable_admin(config)

    assert result is job
    assert job._components.telemetry is None
    assert job._components.admin is not None
    assert job._components.needs_sidecar()
    assert job._components.admin._config is config


def test_enable_telemetry_reuses_existing_mesh_admin():
    config = MeshAdminConfig(admin_addr="myhost:9999")
    job = MockJobTrait().enable_admin(config)
    admin = job._components.admin

    job.enable_telemetry(TelemetryConfig())

    assert admin is not None
    assert job._components.admin is admin
    assert admin._config is config
    assert admin._telemetry is job._components.telemetry


def test_mesh_admin_receives_telemetry_url():
    """Test that admin links to telemetry when both are configured."""
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    _, kwargs = m.ensure_admin.call_args
    assert kwargs.get("telemetry_url") == "http://sidecar"
    assert state.telemetry_url == "http://sidecar"
    assert state.admin_url == "http://localhost:1729"


def test_mesh_admin_receives_snapshot_interval():
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_telemetry(
            TelemetryConfig(snapshot_interval_secs=5.0)
        )
        job.state(cached_path=None)

    assert m.ensure_admin.call_args.kwargs["snapshot_interval_secs"] == 5.0


def test_mesh_admin_without_telemetry_disables_snapshots():
    with _patched_sidecar() as m:
        job = MockJobTrait().enable_admin()
        job.state(cached_path=None)

    _, kwargs = m.ensure_admin.call_args
    assert kwargs["telemetry_url"] is None
    assert kwargs["snapshot_interval_secs"] is None


def test_batch_job_shares_component_runtime_with_wrapped_job():
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        batch = BatchJob(job)
        batch_state = batch.state(cached_path=None)
        job_state = job.state(cached_path=None)

    assert batch_state.query_engine is None
    assert batch_state.query_engine_client is m.query_engine_client_cls.return_value
    assert batch_state.telemetry_url == "http://sidecar"
    assert batch_state.admin_url == "http://localhost:1729"
    assert job_state.query_engine is None
    assert job_state.query_engine_client is m.query_engine_client_cls.return_value
    assert job_state.telemetry_url == "http://sidecar"
    assert job_state.admin_url == "http://localhost:1729"
    assert m.ensure_admin.call_count == 2


def test_batch_job_forwards_connection_input_rebind() -> None:
    job = MockJobTrait(host_names=["hosts"])
    job._rebind_connection_inputs = MagicMock()
    batch = BatchJob(job)
    spec = MockJobTrait(host_names=["hosts"])

    batch._rebind_connection_inputs(spec)

    job._rebind_connection_inputs.assert_called_once_with(spec)


def test_batch_job_forwards_cleanup_log_context() -> None:
    job = MockJobTrait(host_names=["hosts"])
    job._cleanup_log_context = MagicMock(
        return_value={"job_type": "MockJobTrait", "allocation_id": "test"}
    )
    batch = BatchJob(job)

    assert batch._cleanup_log_context() == {
        "job_type": "MockJobTrait",
        "allocation_id": "test",
    }
    job._cleanup_log_context.assert_called_once_with()


def test_mast_job_cleanup_log_context_includes_app_handle() -> None:
    try:
        from monarch._src.job.meta.mast import MASTJob
    except ModuleNotFoundError:
        pytest.skip("monarch._src.job.meta not available (OSS build)")

    job = MASTJob.__new__(MASTJob)
    job._app_handle = "mast_conda:///test-job"

    assert job._cleanup_log_context() == {
        "job_type": "MASTJob",
        "app_handle": "mast_conda:///test-job",
    }


@contextlib.contextmanager
def _patched_sidecar(
    ensure_open_side_effect=None,
    ensure_open_return=None,
):
    with (
        patch("monarch._src.job.job_components.Telemetry") as telemetry_cls,
        patch(
            "monarch._src.job.job_components.install_sidecar_socket_sink"
        ) as install_sink,
        patch("monarch._src.job.job_components.QueryEngineClient") as qec_cls,
        patch(
            "monarch._src.job.job_components.ensure_job_admin",
            return_value="http://localhost:1729",
        ) as ensure_admin,
        patch("monarch._src.job.job_components.this_host") as client_host,
    ):
        ensure_open = telemetry_cls.return_value.ensure_open
        telemetry_info = telemetry_cls.return_value.info
        if ensure_open_side_effect is not None:
            ensure_open.side_effect = ensure_open_side_effect
        else:
            ensure_open.return_value = ensure_open_return or {
                "telemetry_url": "http://sidecar",
                "dashboard_url": "http://dashboard",
                "socket_path": "/tmp/telemetry.sock",
            }
        telemetry_info.return_value = {
            "telemetry_url": "http://sidecar",
            "dashboard_url": "http://dashboard",
            "socket_path": "/tmp/telemetry.sock",
        }
        yield types.SimpleNamespace(
            ensure_open=ensure_open,
            telemetry_info=telemetry_info,
            install_sink=install_sink,
            query_engine_client_cls=qec_cls,
            telemetry_cls=telemetry_cls,
            ensure_admin=ensure_admin,
            client_host=client_host,
        )


def _assert_admin_requested(ensure_admin):
    ensure_admin.assert_called_once()
    apply_id, host_meshes = ensure_admin.call_args.args
    assert isinstance(apply_id, str)
    assert set(host_meshes) == {"hosts"}


def test_mesh_admin_receives_sidecar_telemetry_url():
    """Admin links to sidecar telemetry when the sidecar path is configured."""
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    _, kwargs = m.ensure_admin.call_args
    assert kwargs.get("telemetry_url") == "http://sidecar"
    assert state.telemetry_url == "http://sidecar"
    assert state.admin_url == "http://localhost:1729"


def test_telemetry_uses_sidecar():
    """Telemetry exposes the sidecar query client."""
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert state.query_engine is None
    assert state.query_engine_client is m.query_engine_client_cls.return_value
    assert state.telemetry_url == "http://sidecar"
    assert state.dashboard_url == "http://dashboard"
    m.query_engine_client_cls.assert_called_once_with("http://sidecar")
    m.install_sink.assert_called_once_with("/tmp/telemetry.sock")


def test_telemetry_dashboard_url_printed_only_once(capsys):
    with _patched_sidecar():
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(
            TelemetryConfig(include_dashboard=True)
        )
        job.state(cached_path=None)
        job.state(cached_path=None)

    output = capsys.readouterr().out
    assert output.count("Monarch Dashboard: http://dashboard\n") == 1


def test_sidecar_bootstrap_then_fanout_carry_host_meshes():
    """state() bootstraps the sidecar with empty host_meshes, then fans out
    workers with the materialized host meshes."""
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        job.state(cached_path=None)

    assert m.ensure_open.call_count == 2
    bootstrap_kwargs = m.ensure_open.call_args_list[0].kwargs
    fanout_kwargs = m.ensure_open.call_args_list[1].kwargs
    assert bootstrap_kwargs["host_meshes"] == {}
    assert "spawn_worker_collectors" not in bootstrap_kwargs
    assert set(fanout_kwargs["host_meshes"].keys()) == {"hosts"}
    assert fanout_kwargs["spawn_worker_collectors"] is True
    _assert_admin_requested(m.ensure_admin)


def test_local_job_sidecar_skips_worker_collector_actors():
    """Local sidecar telemetry keeps fan-out procs without collector actors."""
    with _patched_sidecar() as m:
        job = LocalJob(hosts=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert m.ensure_open.call_count == 2
    bootstrap_kwargs = m.ensure_open.call_args_list[0].kwargs
    fanout_kwargs = m.ensure_open.call_args_list[1].kwargs
    assert bootstrap_kwargs["host_meshes"] == {}
    assert "spawn_worker_collectors" not in bootstrap_kwargs
    assert set(fanout_kwargs["host_meshes"].keys()) == {"hosts"}
    assert fanout_kwargs["spawn_worker_collectors"] is False
    _assert_admin_requested(m.ensure_admin)
    assert state.query_engine_client is m.query_engine_client_cls.return_value


def test_process_job_sidecar_skips_worker_collector_actors():
    """ProcessJob sidecar telemetry keeps fan-out procs without collector actors."""
    mock_host_mesh = cast("HostMesh", MagicMock())
    with (
        _patched_sidecar() as m,
        patch.object(ProcessJob, "_create"),
        patch.object(
            ProcessJob,
            "_state",
            return_value=JobState({"hosts": mock_host_mesh}),
        ),
    ):
        job = ProcessJob({"hosts": 1}).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert m.ensure_open.call_count == 2
    bootstrap_kwargs = m.ensure_open.call_args_list[0].kwargs
    fanout_kwargs = m.ensure_open.call_args_list[1].kwargs
    assert bootstrap_kwargs["host_meshes"] == {}
    assert "spawn_worker_collectors" not in bootstrap_kwargs
    assert set(fanout_kwargs["host_meshes"].keys()) == {"hosts"}
    assert fanout_kwargs["spawn_worker_collectors"] is False
    _assert_admin_requested(m.ensure_admin)
    assert state.query_engine_client is m.query_engine_client_cls.return_value


def test_sidecar_worker_fanout_uses_configured_host_meshes():
    """Worker fan-out should spawn telemetry collectors from the same host
    mesh configuration that state() returns to user code."""
    python_exe = "/mnt/app/.venv/bin/python"
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        job._components.mounts._default_python_exe = python_exe
        state = job.state(cached_path=None)

    fanout_hosts = m.ensure_open.call_args_list[1].kwargs["host_meshes"]
    assert fanout_hosts["hosts"].python_executable == python_exe
    assert state.hosts.python_executable == python_exe


def test_sidecar_bootstrap_failure_is_isolated(capsys):
    """A sidecar bootstrap failure disables telemetry and never fails state()."""
    with _patched_sidecar(ensure_open_side_effect=RuntimeError("boom")) as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(
            TelemetryConfig(include_dashboard=True)
        )
        state = job.state(cached_path=None)  # must not raise

    assert state.query_engine_client is None
    assert state.query_engine is None
    m.query_engine_client_cls.assert_not_called()
    assert "Monarch Dashboard:" not in capsys.readouterr().out


def test_sidecar_worker_fanout_failure_is_isolated():
    """A fan-out failure after a successful bootstrap is swallowed; the client
    from bootstrap stays exposed."""
    good = {
        "telemetry_url": "http://sidecar",
        "dashboard_url": "http://dashboard",
        "socket_path": "/tmp/telemetry.sock",
    }
    with _patched_sidecar(
        ensure_open_side_effect=[good, RuntimeError("fanout boom")]
    ) as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)  # must not raise

    assert m.ensure_open.call_count == 2
    _assert_admin_requested(m.ensure_admin)
    assert state.query_engine_client is m.query_engine_client_cls.return_value


def test_telemetry_bootstraps_sidecar_by_default():
    """Telemetry always uses the sidecar."""
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)

    assert m.ensure_open.call_count == 2
    _assert_admin_requested(m.ensure_admin)
    assert state.query_engine is None
    assert state.query_engine_client is m.query_engine_client_cls.return_value


def test_sidecar_query_client_dropped_on_pickle():
    """The sidecar query client is dropped on pickle and re-bootstrapped on the
    next state() (mirrors the legacy query_engine behavior)."""
    with _patched_sidecar() as m:
        job = MockJobTrait(host_names=["hosts"]).enable_telemetry(TelemetryConfig())
        state = job.state(cached_path=None)
        assert state.query_engine_client is m.query_engine_client_cls.return_value

        # __getstate__ drops live handles; the deserialized job is clean.
        loaded = job_loads(job.dumps())
        assert loaded._components.telemetry is not None
        assert loaded._components.telemetry._telemetry_url is None

        # Next state() re-bootstraps the sidecar.
        state = loaded.state(cached_path=None)
        assert state.query_engine_client is m.query_engine_client_cls.return_value


# Tests for LocalJob implementation


def test_local_job():
    """Test LocalJob initialization and state access."""
    # Create a job
    job = LocalJob(hosts=["trainers", "workers", "parameter_servers"])

    # Apply the job
    job.apply()

    # Get the state
    state = job.state()

    # Check that the state has all the host meshes
    assert hasattr(state, "trainers")
    assert hasattr(state, "workers")
    assert hasattr(state, "parameter_servers")


def test_local_job_default_hosts():
    """Test that LocalJob works with default host names."""
    # Create a job with default hosts
    job = LocalJob()

    # Apply the job
    job.apply()

    # Get the state
    state = job.state()

    # Check that the state has the default "hosts" mesh
    assert hasattr(state, "hosts")


def test_local_job_compatibility():
    """Test the can_run method of LocalJob."""
    # LocalJob.can_run always returns False as per implementation
    job = LocalJob()
    mock_job = MockJobTrait()

    # LocalJob should not be able to run any spec
    assert job.can_run(mock_job) is False


train_script = os.path.join(os.path.dirname(__file__), "job_train.py")


def test_train_script_job_state_regular():
    """
    Test that the train.py script picks up the default 'hosts' in regular mode.
    """
    # Path to train.py
    if "FB_XAR_INVOKED_NAME" in os.environ:
        pytest.skip("buck")

    with tempfile.TemporaryDirectory():
        # Run train.py directly (no batch mode) in the temp directory
        env = os.environ.copy()
        if "MONARCH_BATCH_JOB" in env:
            del env["MONARCH_BATCH_JOB"]  # Ensure batch mode is off

        # Set the working directory to the temp directory
        # Execute train.py
        result = subprocess.run(
            [sys.executable, train_script],
            env=env,
            capture_output=True,
            text=True,
        )

        # Print any error output for debugging
        if result.returncode != 0:
            print(f"Script failed with stderr: {result.stderr}")
            print(f"Script stdout: {result.stdout}")

        # Check that the script executed successfully
        assert result.returncode == 0

        # Check output for hosts mesh existence
        assert "hosts True" in result.stdout
        # In non-batch mode, batch_launched_hosts shouldn't be available
        assert "batch_launched_hosts False" in result.stdout


def test_train_script_job_state_batch():
    """
    Test that the train.py script picks up the 'batch_launched_hosts' in batch mode.
    """
    if "FB_XAR_INVOKED_NAME" in os.environ:
        pytest.skip("buck")

    try:
        job = LocalJob(("batch_launched_hosts",))
        job.apply(client_script=train_script)
        status = job.process.wait()
        # pyrefly: ignore [no-matching-overload]
        stdout = open(os.path.join(job._log_dir, "stdout.log"), "r").read()
        # pyrefly: ignore [no-matching-overload]
        stderr = open(os.path.join(job._log_dir, "stderr.log"), "r").read()
        assert status == 0, f"Job failed\nstdout:\n{stdout}\nstderr:\n{stderr}"
        assert "batch_launched_hosts True" in stdout
        # look in job._log_dir for the stdout file which will have the batch_lauched_hosts True
    finally:
        # Clean up
        if os.path.exists(".monarch/job_state.pkl"):
            os.unlink(".monarch/job_state.pkl")


# ── BashActor tests ────────────────────────────────────────────────────────


def _bash(script: str) -> dict:
    """Run a script using the same logic as BashActor.run, bypassing the actor framework."""
    import selectors
    import tempfile

    with tempfile.NamedTemporaryFile(mode="w", suffix=".sh", delete=True) as f:
        f.write(script)
        f.flush()
        proc = subprocess.Popen(
            ["bash", f.name],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        stdout = proc.stdout
        stderr = proc.stderr
        assert stdout is not None
        assert stderr is not None
        stdout_lines: list = []
        stderr_lines: list = []
        sel = selectors.DefaultSelector()
        sel.register(stdout, selectors.EVENT_READ, "stdout")
        sel.register(stderr, selectors.EVENT_READ, "stderr")
        while sel.get_map():
            for key, _ in sel.select():
                # pyre-ignore[16]: fileobj is IO[str] here, not int
                line = key.fileobj.readline()
                if not line:
                    sel.unregister(key.fileobj)
                    continue
                if key.data == "stdout":
                    stdout_lines.append(line)
                else:
                    stderr_lines.append(line)
        sel.close()
        proc.wait()
    return {
        "returncode": proc.returncode,
        "stdout": "".join(stdout_lines),
        "stderr": "".join(stderr_lines),
    }


def test_bash_actor_stdout():
    result = _bash("#!/bin/bash\necho hello\necho world\n")
    assert result["returncode"] == 0
    assert "hello" in result["stdout"]
    assert "world" in result["stdout"]


def test_bash_actor_stderr():
    result = _bash("#!/bin/bash\necho oops >&2\n")
    assert result["returncode"] == 0
    assert "oops" in result["stderr"]


def test_bash_actor_exit_code():
    result = _bash("#!/bin/bash\nexit 42\n")
    assert result["returncode"] == 42


def test_bash_actor_interleaved():
    result = _bash("#!/bin/bash\necho out1\necho err1 >&2\necho out2\necho err2 >&2\n")
    assert result["returncode"] == 0
    assert "out1" in result["stdout"]
    assert "out2" in result["stdout"]
    assert "err1" in result["stderr"]
    assert "err2" in result["stderr"]


def test_bash_actor_large_output():
    """Large output must not deadlock (pipe buffer overflow)."""
    result = _bash("#!/bin/bash\nfor i in $(seq 1 10000); do echo line$i; done\n")
    assert result["returncode"] == 0
    lines = result["stdout"].strip().split("\n")
    assert len(lines) == 10000
    assert lines[0] == "line1"
    assert lines[-1] == "line10000"


# ── BashActor target_ranks tests ──────────────────────────────────────────


def _bash_with_rank(script: str, my_rank: int, target_ranks: list | None) -> dict:
    """Simulate BashActor.run with target_ranks, bypassing the actor framework."""
    if target_ranks is not None and my_rank not in target_ranks:
        return {"returncode": 0, "stdout": "", "stderr": "", "skipped": True}
    return _bash(script)


def test_bash_actor_target_ranks_skipped():
    """Non-targeted ranks should skip execution."""
    result = _bash_with_rank(
        "#!/bin/bash\necho should-not-run\n", my_rank=1, target_ranks=[0]
    )
    assert result.get("skipped") is True
    assert result["returncode"] == 0
    assert result["stdout"] == ""


def test_bash_actor_target_ranks_executed():
    """Targeted ranks should execute normally."""
    result = _bash_with_rank("#!/bin/bash\necho hello\n", my_rank=0, target_ranks=[0])
    assert result.get("skipped") is None
    assert result["returncode"] == 0
    assert "hello" in result["stdout"]


def test_bash_actor_target_ranks_none_runs_all():
    """When target_ranks is None, all ranks execute."""
    result = _bash_with_rank("#!/bin/bash\necho hello\n", my_rank=5, target_ranks=None)
    assert result.get("skipped") is None
    assert result["returncode"] == 0
    assert "hello" in result["stdout"]


# ── Streaming BashActor tests ─────────────────────────────────────────────


def _bash_streaming(script: str) -> dict:
    """Run a script using the same streaming logic as BashActor.run_streaming,
    bypassing the actor framework.  Simulates Port.send() by appending
    tagged lines to a list.
    """
    import selectors

    messages: list[str] = []

    with tempfile.NamedTemporaryFile(mode="w", suffix=".sh", delete=True) as f:
        f.write(script)
        f.flush()
        proc = subprocess.Popen(
            ["bash", f.name],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        stdout = proc.stdout
        stderr = proc.stderr
        assert stdout is not None
        assert stderr is not None
        sel = selectors.DefaultSelector()
        sel.register(stdout, selectors.EVENT_READ, "stdout")
        sel.register(stderr, selectors.EVENT_READ, "stderr")
        while sel.get_map():
            for key, _ in sel.select():
                # pyre-ignore[16]: fileobj is IO[str] here, not int
                line = key.fileobj.readline()
                if not line:
                    sel.unregister(key.fileobj)
                    continue
                tag = "out" if key.data == "stdout" else "err"
                messages.append(f"0:{tag}:{line}")
        sel.close()
        proc.wait()
    messages.append(f"0:rc:{proc.returncode}")

    # Parse messages back into stdout/stderr/returncode
    # Format: "rank:tag:content"
    stdout_parts = []
    stderr_parts = []
    returncode = -1
    for msg in messages:
        if msg.startswith("skip:"):
            continue
        rank_str, tag, content = msg.split(":", 2)
        if tag == "out":
            stdout_parts.append(content)
        elif tag == "err":
            stderr_parts.append(content)
        elif tag == "rc":
            returncode = int(content)

    return {
        "returncode": returncode,
        "stdout": "".join(stdout_parts),
        "stderr": "".join(stderr_parts),
        "messages": messages,
    }


def test_streaming_stdout():
    result = _bash_streaming("#!/bin/bash\necho hello\necho world\n")
    assert result["returncode"] == 0
    assert "hello" in result["stdout"]
    assert "world" in result["stdout"]
    # Verify messages are tagged with rank:tag:content format
    out_msgs = [m for m in result["messages"] if ":out:" in m]
    assert len(out_msgs) == 2
    assert out_msgs[0] == "0:out:hello\n"
    assert out_msgs[1] == "0:out:world\n"
    # Last message is always rank:rc:code
    assert result["messages"][-1] == "0:rc:0"


def test_streaming_stderr():
    result = _bash_streaming("#!/bin/bash\necho oops >&2\n")
    assert result["returncode"] == 0
    assert "oops" in result["stderr"]
    err_msgs = [m for m in result["messages"] if ":err:" in m]
    assert len(err_msgs) == 1
    assert err_msgs[0] == "0:err:oops\n"


def test_streaming_exit_code():
    result = _bash_streaming("#!/bin/bash\nexit 42\n")
    assert result["returncode"] == 42
    assert result["messages"][-1] == "0:rc:42"


def test_streaming_interleaved():
    result = _bash_streaming(
        "#!/bin/bash\necho out1\necho err1 >&2\necho out2\necho err2 >&2\n"
    )
    assert result["returncode"] == 0
    assert "out1" in result["stdout"]
    assert "out2" in result["stdout"]
    assert "err1" in result["stderr"]
    assert "err2" in result["stderr"]
    # Verify we got tagged messages for each line
    out_msgs = [m for m in result["messages"] if ":out:" in m]
    err_msgs = [m for m in result["messages"] if ":err:" in m]
    assert len(out_msgs) == 2
    assert len(err_msgs) == 2


def test_streaming_large_output():
    """Streaming large output must not deadlock."""
    result = _bash_streaming(
        "#!/bin/bash\nfor i in $(seq 1 10000); do echo line$i; done\n"
    )
    assert result["returncode"] == 0
    lines = result["stdout"].strip().split("\n")
    assert len(lines) == 10000
    assert lines[0] == "line1"
    assert lines[-1] == "line10000"
    # Each line should be a separate message
    out_msgs = [m for m in result["messages"] if ":out:" in m]
    assert len(out_msgs) == 10000


def test_streaming_matches_blocking():
    """Streaming mode produces the same stdout/stderr as blocking mode."""
    script = "#!/bin/bash\necho hello\necho oops >&2\necho world\nexit 7\n"
    blocking = _bash(script)
    streaming = _bash_streaming(script)
    assert blocking["returncode"] == streaming["returncode"]
    assert blocking["stdout"] == streaming["stdout"]
    assert blocking["stderr"] == streaming["stderr"]


# ── MASTJob __getstate__ test ──────────────────────────────────────────────


def test_mast_job_get_runner_is_lazy():
    """MASTJob._get_runner uses lazy import to avoid slow top-level loads."""
    import inspect

    try:
        from monarch._src.job.meta.mast import MASTJob
    except ModuleNotFoundError:
        pytest.skip("monarch._src.job.meta not available (OSS build)")

    source = inspect.getsource(MASTJob._get_runner)
    # The import must be inside the method, not at module level.
    assert "from monarch._src.tools.commands import torchx_runner" in source


# ── exec_command tests ─────────────────────────────────────────────────────


def _exec_env():
    """Mock host_mesh -> procs -> bash_actors for driving exec_command.

    procs.stop() returns a returns_future body that flips
    markers["stop_driven"] only when it is actually awaited/driven, so a test can
    prove the finally ran to completion rather than merely that stop() was called.
    Each test configures the endpoint calls (bash_actors.run / run_python).
    """
    markers = {"stop_driven": False}

    @returns_future
    async def _stop_impl() -> None:
        markers["stop_driven"] = True

    bash_actors = MagicMock()
    procs = MagicMock()
    procs.spawn.return_value = bash_actors
    procs.stop.return_value = _stop_impl()
    host_mesh = MagicMock()
    host_mesh.spawn_procs.return_value = procs
    return host_mesh, procs, bash_actors, markers


def _results_future(pairs):
    """A real Future resolving to pairs, an iterable of (rank_key, result)."""

    return Future._from_handle(_ready_handle(pairs))


def test_exec_command_returns_max_returncode():
    """exec_command returns the maximum return code across ranks."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [
            ("rank0", {"returncode": 0, "stdout": "", "stderr": ""}),
            ("rank1", {"returncode": 7, "stdout": "", "stderr": ""}),
        ]
    )
    assert exec_command(host_mesh, ["echo", "hi"]).get() == 7


def test_exec_command_reports_signal_failure_and_tags_execution_before_cleanup():
    from monarch._rust_bindings.monarch_hyperactor.shape import (
        Extent,
        Point,
        Region,
        Slice,
    )

    host_mesh, _procs, bash_actors, markers = _exec_env()
    host_mesh._region = Region(["hosts"], Slice(offset=0, sizes=[1], strides=[1]))
    _procs._region = host_mesh._region
    native_rank = Point(0, Extent(["hosts"], [1]))
    bash_actors.run.call.return_value = _results_future(
        [(native_rank, {"returncode": -9, "stdout": "", "stderr": "terminated"})]
    )
    observed = []

    def report(rank, result):
        observed.append((rank, result["returncode"], markers["stop_driven"]))

    identifier = "a" * 32
    assert (
        exec_command(
            host_mesh,
            ["python", "train.py"],
            _execution_id=identifier,
            _result_callback=report,
        ).get()
        == 137
    )
    assert observed == [
        (
            {
                "flat_rank": 0,
                "coordinates": {"hosts": 0},
                "host_rank": 0,
                "label": "rank 0 (hosts=0)",
            },
            -9,
            False,
        )
    ]
    assert markers["stop_driven"]
    host_mesh.spawn_procs.assert_called_once_with(
        name=f"exec_{identifier}", per_host=None
    )


def test_direct_exec_command_signal_is_nonzero_without_recording():
    host_mesh, _procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": -9, "stdout": "", "stderr": "killed"})]
    )
    assert exec_command(host_mesh, ["sleep", "60"]).get() == 137
    assert markers["stop_driven"]
    host_mesh.spawn_procs.assert_called_once_with(per_host=None)


def test_exec_command_drives_cleanup_on_success():
    """procs.stop() is driven to completion on the happy path."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"]).get()
    assert markers["stop_driven"]
    procs.stop.assert_called_once()


def test_exec_command_drives_cleanup_on_error():
    """The finally must drive procs.stop() to completion even when the run raises."""

    class _Boom(Exception):
        pass

    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.side_effect = _Boom("run failed")
    with pytest.raises(_Boom):
        exec_command(host_mesh, ["echo", "hi"]).get()
    # Proves the finally did real async work, not merely that stop() was called.
    assert markers["stop_driven"]
    procs.stop.assert_called_once()


def test_exec_command_dispatches_to_run_python_for_py_scripts():
    """A .py command routes to run_python.call, not run.call."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run_python.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    exec_command(host_mesh, ["train.py", "--flag"]).get()
    bash_actors.run_python.call.assert_called_once()
    bash_actors.run.call.assert_not_called()


def test_exec_command_dispatches_to_run_for_shell_commands():
    """A non-.py command builds a bash script and routes to run.call."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"]).get()
    bash_actors.run.call.assert_called_once()
    bash_actors.run_python.call.assert_not_called()
    script = bash_actors.run.call.call_args.args[0]
    assert script.startswith("#!/bin/bash")
    assert "echo hi" in script


def test_exec_command_slices_by_point():
    """point= selects a sub-mesh via host_mesh.slice(**point)."""
    host_mesh, procs, bash_actors, _markers = _exec_env()
    sliced = MagicMock()
    sliced.spawn_procs.return_value = procs
    host_mesh.slice.return_value = sliced
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"], point={"gpu": 2}).get()
    host_mesh.slice.assert_called_once_with(gpu=2)
    sliced.spawn_procs.assert_called_once()


def test_exec_command_slices_by_rank():
    """rank= selects a single rank via flatten('rank').slice(rank=...)."""
    host_mesh, procs, bash_actors, _markers = _exec_env()
    flattened = MagicMock()
    sliced = MagicMock()
    host_mesh.flatten.return_value = flattened
    flattened.slice.return_value = sliced
    sliced.spawn_procs.return_value = procs
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"], rank=3).get()
    host_mesh.flatten.assert_called_once_with("rank")
    flattened.slice.assert_called_once_with(rank=3)


def test_exec_command_prints_output_when_no_output_dir(capsys):
    """With no output_dir, each rank's stdout is echoed to the caller."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "HELLO", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"]).get()
    assert "HELLO" in capsys.readouterr().out


def test_exec_command_output_dir_suppresses_printing(capsys):
    """With output_dir set, stdout/stderr are not echoed to the caller."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "SHOULD_NOT_PRINT", "stderr": ""})]
    )
    exec_command(host_mesh, ["echo", "hi"], output_dir="/tmp/out").get()
    assert "SHOULD_NOT_PRINT" not in capsys.readouterr().out


@pytest.mark.timeout(120)
@isolate_in_subprocess
def test_exec_command_gives_each_process_its_own_output_files(tmp_path):
    """Processes on one host write their output files to separate directories."""
    with scoped_state(ProcessJob({"hosts": 2}), cached_path=None) as state:
        returncode = exec_command(
            state.hosts,
            ["bash", "-c", "echo $MONARCH_RANK_hosts $MONARCH_RANK_gpu"],
            output_dir=str(tmp_path / "hosts_${hosts}" / "$SUBDIR"),
            per_host={"gpu": 2},
        ).get()
    assert returncode == 0
    for host in range(2):
        for gpu in range(2):
            process_dir = tmp_path / f"hosts_{host}" / f"hosts_{host}_gpu_{gpu}"
            assert (process_dir / "stdout.txt").read_text() == f"{host} {gpu}\n"


@pytest.mark.timeout(10)
def test_exec_command_starts_before_observation_and_survives_discard():
    """Calling commits the command; discarding its observer does not cancel it."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    selected = MagicMock()
    selected.spawn_procs.return_value = procs
    host_mesh.slice.return_value = selected
    command_entered = threading.Event()
    release_command = threading.Event()

    def run_command(*_args, **_kwargs):
        command_entered.set()
        if not release_command.wait(timeout=2):
            raise TimeoutError("command release was not signalled")
        return _results_future(
            [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
        )

    bash_actors.run.call.side_effect = run_command

    discarded = exec_command(host_mesh, ["echo", "hi"], point={"gpu": 2})
    try:
        assert command_entered.wait(timeout=2)
        del discarded
        release_command.set()
        deadline = time.monotonic() + 2
        while not markers["stop_driven"] and time.monotonic() < deadline:
            time.sleep(0.005)
        assert markers["stop_driven"]
    finally:
        release_command.set()

    host_mesh.slice.assert_called_once_with(gpu=2)
    host_mesh.spawn_procs.assert_not_called()
    selected.spawn_procs.assert_called_once_with(per_host=None)
    procs.spawn.assert_called_once()
    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()


def test_exec_command_returns_ordinary_handle_backed_future():
    """The eager operation uses the standard Future and Handle path."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )

    result = exec_command(host_mesh, ["echo", "hi"])

    assert type(result) is Future
    assert isinstance(result._as_handle(), Handle)
    assert result.get() == 0


def test_exec_command_observes_command_with_get_only():
    """Command results need only the public blocking observation method."""

    class GetOnlyResult:
        def __init__(self) -> None:
            self.calls = 0

        def get(self):
            self.calls += 1
            return [("rank0", {"returncode": 3, "stdout": "", "stderr": ""})]

    host_mesh, _procs, bash_actors, _markers = _exec_env()
    command_result = GetOnlyResult()
    bash_actors.run.call.return_value = command_result

    assert exec_command(host_mesh, ["exit", "3"]).get() == 3
    assert command_result.calls == 1


@pytest.mark.timeout(10)
def test_exec_command_waits_for_handle_backed_cleanup():
    """Completion waits for a real Handle-backed cleanup operation."""
    host_mesh, procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    cleanup = _make_handle_probe("success")
    cleanup_called = threading.Event()

    def stop():
        cleanup_called.set()
        return Future._from_handle(cleanup._handle)

    procs.stop.side_effect = stop
    result = exec_command(host_mesh, ["echo", "hi"])

    try:
        assert cleanup_called.wait(timeout=2)
        with pytest.raises(TimeoutError):
            result.get(timeout=0.05)
        cleanup._release()
        assert result.get(timeout=2) == 0
    finally:
        cleanup._release()
        deadline = time.monotonic() + 2
        while not cleanup._completed and time.monotonic() < deadline:
            time.sleep(0.005)

    assert cleanup._completed
    procs.stop.assert_called_once()


def test_exec_command_context_failure_is_synchronous():
    """Context bootstrap fails before the background worker can start."""
    error = RuntimeError("context failed")
    host_mesh = MagicMock()

    with (
        patch("monarch._src.job.job.context", side_effect=error),
        patch("monarch._src.job.job._start_exec_command") as start,
        pytest.raises(RuntimeError) as raised,
    ):
        exec_command(host_mesh, ["echo", "hi"])

    assert raised.value is error
    start.assert_not_called()
    host_mesh.spawn_procs.assert_not_called()


def test_exec_command_worker_construction_failure_is_synchronous():
    """Thread construction failure raises before a Future or command exists."""
    error = RuntimeError("thread construction failed")
    host_mesh = MagicMock()

    with (
        patch("monarch._src.job.job.context", return_value=object()),
        patch("monarch._src.job.job.threading.Thread", side_effect=error),
        pytest.raises(RuntimeError) as raised,
    ):
        exec_command(host_mesh, ["echo", "hi"])

    assert raised.value is error
    host_mesh.spawn_procs.assert_not_called()


def test_exec_command_worker_start_failure_is_synchronous():
    """Thread startup failure raises before a Future or command exists."""
    error = RuntimeError("thread start failed")
    host_mesh = MagicMock()

    with (
        patch("monarch._src.job.job.context", return_value=object()),
        patch.object(threading.Thread, "start", side_effect=error),
        pytest.raises(RuntimeError) as raised,
    ):
        exec_command(host_mesh, ["echo", "hi"])

    assert raised.value is error
    host_mesh.spawn_procs.assert_not_called()


@pytest.mark.timeout(10)
def test_exec_command_context_reset_failure_settles_result():
    """Context restoration failure settles the Handle after cleanup."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    error = RuntimeError("context reset failed")

    with (
        patch("monarch._src.job.job.context", return_value=object()),
        patch("monarch._src.job.job._reset_context", side_effect=error),
    ):
        result = exec_command(host_mesh, ["echo", "hi"])
        with pytest.raises(RuntimeError) as raised:
            result.get(timeout=2)

    assert raised.value is error
    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_preserves_context_on_worker():
    """The Python worker installs the Monarch context captured by the caller."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    captured_context = object()
    observed_contexts = []
    observed_runtime_contexts = []

    def run_command(*_args, **_kwargs):
        observed_contexts.append(current_context())
        observed_runtime_contexts.append(_is_in_tokio_runtime())
        return _results_future(
            [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
        )

    bash_actors.run.call.side_effect = run_command

    with patch("monarch._src.job.job.context", return_value=captured_context):
        result = exec_command(host_mesh, ["echo", "hi"])

    assert result.get() == 0
    assert observed_contexts == [captured_context]
    assert observed_runtime_contexts == [False]


@pytest.mark.timeout(10)
def test_exec_command_invalid_observation_does_not_cancel():
    """Rejected observers do not cancel the eagerly running command."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    command_entered = threading.Event()
    release_command = threading.Event()

    def run_command(*_args, **_kwargs):
        command_entered.set()
        if not release_command.wait(timeout=2):
            raise TimeoutError("command release was not signalled")
        return _results_future(
            [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
        )

    bash_actors.run.call.side_effect = run_command
    result = exec_command(host_mesh, ["echo", "hi"])

    try:
        assert command_entered.wait(timeout=2)
        for invalid_timeout in (-1, float("nan"), float("inf")):
            with pytest.raises(ValueError, match="invalid timeout"):
                result.get(invalid_timeout)
        with pytest.raises(RuntimeError, match="requires a running asyncio"):
            result.as_asyncio()
        with pytest.raises(WouldBlockRuntime):
            _call_in_tokio_context(result.get)
    finally:
        release_command.set()

    assert result.get(timeout=2) == 0
    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_timeout_does_not_cancel():
    """A timed-out observer leaves the command and cleanup running."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    command_entered = threading.Event()
    release_command = threading.Event()

    def run_command(*_args, **_kwargs):
        command_entered.set()
        if not release_command.wait(timeout=2):
            raise TimeoutError("command release was not signalled")
        return _results_future(
            [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
        )

    bash_actors.run.call.side_effect = run_command
    result = exec_command(host_mesh, ["echo", "hi"])

    try:
        assert command_entered.wait(timeout=2)
        with pytest.raises(TimeoutError):
            result.get(timeout=0.05)
        release_command.set()
        assert result.get(timeout=2) == 0
    finally:
        release_command.set()

    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_get_on_asyncio_loop_warns_and_completes():
    """Blocking observation on asyncio retains the ordinary Future warning."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )
    result = exec_command(host_mesh, ["echo", "hi"])

    async def observe():
        with pytest.warns(UserWarning, match="running asyncio event loop"):
            return result.get(timeout=2)

    assert asyncio.run(observe()) == 0


@pytest.mark.timeout(10)
def test_exec_command_worker_exits_after_completion():
    """The Python worker terminates after publishing the command result."""
    task_directory = "/proc/self/task"
    if not os.path.isdir(task_directory):
        pytest.skip("requires Linux task information")

    host_mesh, _procs, bash_actors, _markers = _exec_env()
    command_entered = threading.Event()
    release_command = threading.Event()
    worker_native_id = []

    def run_command(*_args, **_kwargs):
        worker_native_id.append(threading.get_native_id())
        command_entered.set()
        if not release_command.wait(timeout=2):
            raise TimeoutError("command release was not signalled")
        return _results_future(
            [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
        )

    bash_actors.run.call.side_effect = run_command
    result = exec_command(host_mesh, ["echo", "hi"])

    try:
        assert command_entered.wait(timeout=2)
        worker_path = f"{task_directory}/{worker_native_id[0]}"
        assert os.path.exists(worker_path)
        release_command.set()
        assert result.get(timeout=2) == 0
    finally:
        release_command.set()

    deadline = time.monotonic() + 2
    while os.path.exists(worker_path) and time.monotonic() < deadline:
        time.sleep(0.005)
    assert not os.path.exists(worker_path)


@pytest.mark.timeout(15)
def test_exec_command_normal_shutdown_waits_for_worker():
    """Normal interpreter shutdown waits for committed Handle-backed work."""
    child_code = textwrap.dedent(
        """
        import pathlib
        import sys
        import threading

        from monarch._rust_bindings.monarch_hyperactor.testing import _make_handle_probe
        from monarch._src.job.job import _start_exec_command
        from monarch.actor import context

        marker = pathlib.Path(sys.argv[1])
        entered = threading.Event()
        probe = _make_handle_probe("success")

        def operation():
            entered.set()
            probe._handle.get()
            marker.write_text("completed")
            return 0

        _start_exec_command(context(), operation)

        if not entered.wait(timeout=2):
            probe._release()
            raise TimeoutError("exec_command worker did not start")

        # This CPython hook runs immediately before non-daemon threads are
        # joined, so releasing here proves shutdown waits for the worker.
        threading._register_atexit(probe._release)
        """
    )

    with tempfile.TemporaryDirectory() as directory:
        marker = os.path.join(directory, "worker-completed")
        result = subprocess.run(
            [sys.executable, "-c", child_code, marker],
            capture_output=True,
            text=True,
            timeout=10,
        )

        assert result.returncode == 0, (
            f"child exited with {result.returncode}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )
        with open(marker) as completed:
            assert completed.read() == "completed"


@pytest.mark.timeout(10)
def test_exec_command_repeated_get_spawns_and_cleans_up_once():
    """Repeated blocking observation replays one command result."""
    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 4, "stdout": "", "stderr": ""})]
    )

    result = exec_command(host_mesh, ["exit", "4"])
    assert result.get() == 4
    assert result.get() == 4

    host_mesh.spawn_procs.assert_called_once_with(per_host=None)
    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_reobserved_asyncio_shares_one_run():
    """Repeated asyncio observation shares the running command producer."""
    gate = {"entries": 0, "released": False, "completed": False}

    handle, completer = _new_handle_pair()

    def gated_results(*_args, **_kwargs):
        gate["entries"] += 1
        return Future._from_handle(handle)

    def release_results():
        gate["released"] = True
        if gate["completed"]:
            return
        gate["completed"] = True
        completer.set_result([("rank0", {"returncode": 5, "stdout": "", "stderr": ""})])

    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.side_effect = gated_results
    result = exec_command(host_mesh, ["exit", "5"])

    async def observe_twice():
        first = result.as_asyncio()
        second = result.as_asyncio()

        async def wait_for_entry():
            while gate["entries"] == 0:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(wait_for_entry(), timeout=2)
        assert not first.done()
        assert not second.done()
        release_results()
        return await asyncio.wait_for(asyncio.gather(first, second), timeout=2)

    try:
        observed = asyncio.run(observe_twice())
    finally:
        original_error = sys.exc_info()[1]
        release_results()
        try:
            drained = result.get(timeout=2)
        except BaseException as cleanup_error:
            if original_error is None:
                raise
            original_error.add_note(f"cleanup also failed: {cleanup_error!r}")

    assert observed == [5, 5]
    assert drained == 5
    assert gate == {"entries": 1, "released": True, "completed": True}
    host_mesh.spawn_procs.assert_called_once_with(per_host=None)
    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_dispatches_to_run_python_for_dash_m():
    """A -m command routes to run_python.call, not run.call."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run_python.call.return_value = _results_future(
        [("rank0", {"returncode": 0, "stdout": "", "stderr": ""})]
    )

    exec_command(host_mesh, ["-m", "pkg.mod"]).get()

    bash_actors.run_python.call.assert_called_once()
    bash_actors.run.call.assert_not_called()


@pytest.mark.timeout(10)
def test_exec_command_forwards_env_workdir_per_host_and_output_dir(capsys):
    """exec_command forwards process and Python-command configuration."""
    host_mesh, _procs, bash_actors, _markers = _exec_env()
    bash_actors.run_python.call.return_value = _results_future(
        [
            (
                "rank0",
                {
                    "returncode": 0,
                    "stdout": "REDIRECTED_STDOUT",
                    "stderr": "REDIRECTED_STDERR",
                },
            )
        ]
    )
    env = {"MODE": "test"}
    per_host = {"gpu": 2}

    assert (
        exec_command(
            host_mesh,
            ["-m", "pkg.mod"],
            env=env,
            workdir="/work",
            output_dir="/logs",
            per_host=per_host,
        ).get()
        == 0
    )

    host_mesh.spawn_procs.assert_called_once_with(per_host=per_host)
    bash_actors.run_python.call.assert_called_once_with(
        ["-m", "pkg.mod"],
        env=env,
        workdir="/work",
        client_cwd=os.getcwd(),
        output_dir="/logs",
    )
    captured = capsys.readouterr()
    captured_output = captured.out + captured.err
    assert "REDIRECTED_STDOUT" not in captured_output
    assert "REDIRECTED_STDERR" not in captured_output


@pytest.mark.timeout(10)
def test_exec_command_drives_cleanup_on_base_exception():
    """A BaseException raised while awaiting the command still drives cleanup."""

    class _CommandAbort(BaseException):
        pass

    command_error = _CommandAbort("command aborted")

    handle, completer = _new_handle_pair()
    completer.set_exception(command_error)

    host_mesh, procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = Future._from_handle(handle)

    result = exec_command(host_mesh, ["echo", "hi"])
    for _ in range(2):
        with pytest.raises(_CommandAbort) as raised:
            result.get()
        assert raised.value is command_error

    procs.stop.assert_called_once()
    assert markers["stop_driven"]


@pytest.mark.timeout(10)
def test_exec_command_cleanup_failure_supersedes_command_failure():
    """An awaited cleanup failure surfaces with the command failure as context."""

    class _CommandError(Exception):
        pass

    class _CleanupError(Exception):
        pass

    command_error = _CommandError("command failed")
    cleanup_error = _CleanupError("cleanup failed")
    cleanup_calls = 0

    handle, completer = _new_handle_pair()
    completer.set_exception(command_error)

    @returns_future
    async def fail_cleanup():
        nonlocal cleanup_calls
        cleanup_calls += 1
        raise cleanup_error

    bash_actors = MagicMock()
    procs = MagicMock()
    procs.spawn.return_value = bash_actors
    host_mesh = MagicMock()
    host_mesh.spawn_procs.return_value = procs
    bash_actors.run.call.return_value = Future._from_handle(handle)
    procs.stop.return_value = fail_cleanup()
    result = exec_command(host_mesh, ["echo", "hi"])

    for _ in range(2):
        with pytest.raises(_CleanupError) as raised:
            result.get()
        assert raised.value is cleanup_error
        assert raised.value.__context__ is command_error

    procs.stop.assert_called_once()
    assert cleanup_calls == 1


@pytest.mark.timeout(10)
def test_exec_command_observer_cancellation_still_cleans_up():
    """Cancelling one observer does not abort a command that already started."""
    state = {
        "command_entries": 0,
        "command_released": False,
        "command_completions": 0,
        "cleanup_entries": 0,
        "cleanup_released": False,
        "cleanup_completions": 0,
    }

    handle, completer = _new_handle_pair()

    def gated_command(*_args, **_kwargs):
        state["command_entries"] += 1
        return Future._from_handle(handle)

    def release_command():
        state["command_released"] = True
        if state["command_completions"]:
            return
        state["command_completions"] += 1
        completer.set_result([("rank0", {"returncode": 6, "stdout": "", "stderr": ""})])

    @returns_future
    async def gated_cleanup():
        state["cleanup_entries"] += 1
        while not state["cleanup_released"]:
            await asyncio.sleep(0.005)
        state["cleanup_completions"] += 1

    bash_actors = MagicMock()
    procs = MagicMock()
    procs.spawn.return_value = bash_actors
    procs.stop.return_value = gated_cleanup()
    host_mesh = MagicMock()
    host_mesh.spawn_procs.return_value = procs
    bash_actors.run.call.side_effect = gated_command
    result = exec_command(host_mesh, ["exit", "6"])

    async def cancel_after_start():
        observer = result.as_asyncio()

        async def wait_for_command_entry():
            while state["command_entries"] == 0:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(wait_for_command_entry(), timeout=2)
        assert state["command_entries"] == 1
        assert state["command_completions"] == 0
        assert observer.cancel()
        assert observer.cancelled()
        release_command()

        retained_observer = result.as_asyncio()

        async def wait_for_cleanup_entry():
            while state["cleanup_entries"] == 0:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(wait_for_cleanup_entry(), timeout=2)
        assert state["command_completions"] == 1
        assert state["cleanup_entries"] == 1
        assert state["cleanup_completions"] == 0
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                asyncio.shield(retained_observer),
                timeout=0.05,
            )
        assert not retained_observer.done()
        assert state["cleanup_completions"] == 0
        state["cleanup_released"] = True
        return await asyncio.wait_for(retained_observer, timeout=2)

    try:
        observed = asyncio.run(cancel_after_start())
    finally:
        original_error = sys.exc_info()[1]
        release_command()
        state["cleanup_released"] = True
        try:
            drained = result.get(timeout=2)
        except BaseException as cleanup_error:
            if original_error is None:
                raise
            original_error.add_note(f"cleanup also failed: {cleanup_error!r}")

    assert observed == 6
    assert drained == 6
    assert state == {
        "command_entries": 1,
        "command_released": True,
        "command_completions": 1,
        "cleanup_entries": 1,
        "cleanup_released": True,
        "cleanup_completions": 1,
    }
    host_mesh.spawn_procs.assert_called_once_with(per_host=None)
    bash_actors.run.call.assert_called_once()
    procs.stop.assert_called_once()


def test_exec_command_optional_rank_reporting_failure_keeps_exit_and_cleanup():
    host_mesh, _procs, bash_actors, markers = _exec_env()
    bash_actors.run.call.return_value = _results_future(
        [("rank0", {"returncode": 7, "stdout": "", "stderr": ""})]
    )

    def fail_report(*args):
        raise OSError("telemetry unavailable")

    assert exec_command(host_mesh, ["false"], _result_callback=fail_report).get() == 7
    assert markers["stop_driven"]


@pytest.mark.parametrize(
    "selected,proc_shape,local_rank,per_host,expected",
    [
        ((0, [4], [1]), (["hosts"], [4]), 2, None, (2, {"hosts": 2})),
        ((2, [], []), ([], []), 0, None, (2, {"hosts": 2})),
        ((2, [], []), (["gpu"], [2]), 1, {"gpu": 2}, (5, {"hosts": 2, "gpu": 1})),
        (
            (0, [4], [1]),
            (["hosts", "gpu"], [4, 2]),
            5,
            {"gpu": 2},
            (5, {"hosts": 2, "gpu": 1}),
        ),
        (
            (2, [], []),
            (["gpu", "cpu"], [2, 3]),
            5,
            {"gpu": 2, "cpu": 3},
            (17, {"hosts": 2, "gpu": 1, "cpu": 2}),
        ),
        (
            (0, [2], [2]),
            (["hosts", "gpu", "cpu"], [2, 2, 3]),
            11,
            {"gpu": 2, "cpu": 3},
            (17, {"hosts": 2, "gpu": 1, "cpu": 2}),
        ),
    ],
)
def test_original_rank_identity_survives_slices_and_per_host(
    selected, proc_shape, local_rank, per_host, expected
):
    from types import SimpleNamespace

    from monarch._rust_bindings.monarch_hyperactor.shape import (
        Extent,
        Point,
        Region,
        Slice,
    )
    from monarch._src.job.job import _execution_rank_identity

    original = SimpleNamespace(
        _region=Region(["hosts"], Slice(offset=0, sizes=[4], strides=[1]))
    )
    offset, sizes, strides = selected
    selected_mesh = SimpleNamespace(
        _region=Region(
            ["hosts"] if sizes else [],
            Slice(offset=offset, sizes=sizes, strides=strides),
        )
    )
    labels, proc_sizes = proc_shape
    proc_strides = [math.prod(proc_sizes[i + 1 :]) for i in range(len(proc_sizes))]
    procs = SimpleNamespace(
        _region=Region(labels, Slice(offset=0, sizes=proc_sizes, strides=proc_strides))
    )
    result = _execution_rank_identity(
        original,
        selected_mesh,
        procs,
        Point(local_rank, Extent(labels, proc_sizes)),
        per_host,
    )
    assert (result["flat_rank"], result["coordinates"]) == expected
    assert result["host_rank"] == 2


@pytest.mark.parametrize("per_host", [{"gpu": 0}, {"gpu": 2, "cpu": 0}])
def test_empty_proc_mesh_has_no_execution_rank_identity(per_host):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from monarch._src.job.job import _execution_rank_identity

    with pytest.raises(ValueError, match="Empty process meshes"):
        _execution_rank_identity(
            MagicMock(), MagicMock(), MagicMock(), SimpleNamespace(rank=0), per_host
        )
