# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Tests for installing a TLS peer policy from ``MONARCH_TLS_PEER_POLICY``.

A registered policy stays in place for the life of the process. Tests that
set up a policy run in fresh subprocesses so each starts with an empty policy
slot and a policy runtime that has yet to be initialized.

Registration leaves the runtime uninitialized (PP-4 in
``monarch_hyperactor/src/peer_policy.rs``). The adapter starts
the runtime when it first needs to check a connection.
"""

import logging
import subprocess
import threading
import time
from pathlib import Path
from unittest.mock import patch

import isolate_in_subprocess as isolation
import peer_policy_installers
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor import host_mesh
from monarch._rust_bindings.monarch_hyperactor.peer_policy import register_peer_policy
from monarch._rust_bindings.monarch_hyperactor.runtime import (
    _data_plane_shutdown_started,
)
from monarch._rust_bindings.monarch_hyperactor.testing import (
    _policy_runtime_built,
    _start_peer_policy_call,
)
from monarch._src.actor import actor_mesh, bootstrap
from monarch._src.actor.peer_policy import ensure_peer_policy_installed, logger

# One more than Tokio's semaphore can hold on a 64-bit target.
TOO_MANY_PENDING = str((2**64 - 1 >> 3) + 1)

# How long the parent waits for most test subprocesses to report back and exit.
TIMEOUT = 60.0


def _spec(installer: str) -> dict[str, str]:
    """Set the child process's installer to a function in the test fixture."""
    return {"MONARCH_TLS_PEER_POLICY": f"peer_policy_installers:{installer}"}


class _Records(logging.Handler):
    """Capture Monarch's policy setup messages for assertions."""

    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []
        logger.addHandler(self)
        logger.setLevel(logging.INFO)

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _nothing_registered() -> bool:
    """Check whether the policy slot was empty by trying to fill it.

    On success, the test callback occupies the slot for the rest of this
    subprocess.
    """
    return register_peer_policy(peer_policy_installers.admits)


@isolate_in_subprocess(timeout=TIMEOUT)
def test_unset_variable_installs_nothing() -> None:
    # This case relies on the test runner leaving MONARCH_TLS_PEER_POLICY unset.
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 0
    assert _nothing_registered()


@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_installer_runs_once_and_its_policy_is_registered() -> None:
    ensure_peer_policy_installed()
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 1, "the installer ran once"
    assert not _nothing_registered(), "its policy is registered"
    assert not _policy_runtime_built(), "registering built no runtime"


@isolate_in_subprocess(env=_spec("returns_none"), timeout=TIMEOUT)
def test_installer_returning_none_registers_nothing() -> None:
    records = _Records()
    ensure_peer_policy_installed()
    assert any("returned None" in message for message in records.messages)
    assert _nothing_registered()
    assert not _policy_runtime_built()


@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_failing_installer_registers_nothing_and_is_not_retried() -> None:
    records = _Records()
    ensure_peer_policy_installed()
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 1, "the installer wasn't retried"
    assert any("failed" in message for message in records.messages)
    assert _nothing_registered()
    assert not _policy_runtime_built()


@isolate_in_subprocess(
    env={"MONARCH_TLS_PEER_POLICY": "no_such_module_for_peer_policy:installer"},
    timeout=TIMEOUT,
)
def test_installer_that_cannot_be_imported_registers_nothing() -> None:
    records = _Records()
    ensure_peer_policy_installed()
    assert any("failed" in message for message in records.messages)
    assert _nothing_registered()


@isolate_in_subprocess(env=_spec("returns_a_non_callable"), timeout=TIMEOUT)
def test_installer_returning_a_non_callable_registers_nothing() -> None:
    records = _Records()
    ensure_peer_policy_installed()
    assert any("isn't callable" in message for message in records.messages)
    assert _nothing_registered()


@isolate_in_subprocess(
    env={
        **_spec("returns_admits"),
        "HYPERACTOR_TLS_PEER_POLICY_MAX_PENDING": TOO_MANY_PENDING,
    },
    timeout=TIMEOUT,
)
def test_cap_too_large_is_logged_and_builds_no_runtime() -> None:
    # With this limit still set, the registration probe would be refused too.
    # The Rust test test_registration_refused_for_a_large_cap_registers_nothing
    # checks that the policy slot stays empty (ADM-4 in
    # hyperactor/src/channel/admission.rs).
    records = _Records()
    ensure_peer_policy_installed()
    assert any("couldn't register" in message for message in records.messages)
    assert not _policy_runtime_built()


class _Stop(Exception):
    """Stop at a mocked startup call or simulate a parent failure after launch."""


def _stop_if_installed(*args: object, **kwargs: object) -> None:
    """Check that the installer ran by the time Python calls native startup.

    This replaces the native call, so the test stops before opening any
    listeners.
    """
    assert peer_policy_installers.calls == 1, "the installer ran before start-up"
    raise _Stop


@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_worker_loop_installs_the_policy_before_starting() -> None:
    with patch.object(
        bootstrap, "_native_start_worker_loop_forever", side_effect=_stop_if_installed
    ):
        with pytest.raises(_Stop):
            bootstrap.start_worker_loop_forever(
                ca="trust_all_connections", address="tcp://127.0.0.1:0"
            )


@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_worker_loop_until_shutdown_installs_the_policy_before_starting() -> None:
    with patch.object(
        bootstrap,
        "_native_start_worker_loop_until_shutdown",
        side_effect=_stop_if_installed,
    ):
        with pytest.raises(_Stop):
            bootstrap.run_worker_loop_until_shutdown(
                ca="trust_all_connections", address="tcp://127.0.0.1:0"
            )


@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_client_installs_the_policy_before_bootstrapping() -> None:
    with patch.object(host_mesh, "bootstrap_host", side_effect=_stop_if_installed):
        with pytest.raises(_Stop):
            actor_mesh._init_client_context()


@isolate_in_subprocess(timeout=TIMEOUT)
def _exit_with_a_call_in_flight(marker: str, record: str) -> None:
    """Start one policy call and let the child exit with the call still running."""
    started = threading.Event()

    def admit(chain: list[bytes], ctx: dict[str, str]) -> bool:
        started.set()
        deadline = time.monotonic() + 10
        while not _data_plane_shutdown_started():
            if time.monotonic() > deadline:
                raise TimeoutError("data-plane shutdown didn't begin")
            time.sleep(0.001)
        # Release the GIL during the sleep so interpreter teardown can
        # proceed unless Monarch waits for the callback to finish.
        time.sleep(0.3)
        Path(marker).write_text("saw shutdown begin")
        return False

    _start_peer_policy_call(admit, record)
    assert started.wait(10), "the call started"
    # The child now exits normally. Its atexit hook shuts down the
    # data-plane runtimes before Python finalizes the interpreter.


def test_exit_waits_for_an_in_flight_call_before_finalization(
    tmp_path: Path,
) -> None:
    """Check that shutdown lets an active policy call finish before Python exits.

    The callback sleeps for 300 ms after shutdown begins, within the
    runtime's one-second shutdown wait. It then writes the marker. The
    Rust test helper writes the verdict after the adapter returns. The
    parent checks both files after the child exits.
    """
    marker = tmp_path / "marker"
    record = tmp_path / "verdict"
    _exit_with_a_call_in_flight(str(marker), str(record))
    assert marker.read_text() == "saw shutdown begin"
    assert "refused the peer" in record.read_text()


@isolate_in_subprocess(timeout=2.0)
def _hang() -> None:
    time.sleep(3600)


def test_a_stuck_subprocess_is_killed_and_the_test_fails() -> None:
    """Check that the parent reports a stuck subprocess within a bounded time."""
    started = time.monotonic()
    # pytest.fail() raises a pytest outcome derived from BaseException.
    with pytest.raises(BaseException, match="didn't exit within"):
        _hang()
    assert time.monotonic() - started < 30


def test_a_parent_failure_after_launch_kills_the_subprocess() -> None:
    """Check cleanup when the parent raises right after launching the child."""
    launched: list[subprocess.Popen[bytes]] = []

    def fail(proc: subprocess.Popen[bytes]) -> None:
        launched.append(proc)
        raise _Stop

    with patch.object(isolation, "_after_launch", fail):
        with pytest.raises(_Stop):
            _hang()
    (proc,) = launched
    assert proc.returncode is not None, "the subprocess was reaped"
    assert proc.stdout is not None and proc.stdout.closed, "its result pipe is closed"


@isolate_in_subprocess(timeout=TIMEOUT)
def _fails_loudly() -> None:
    raise AssertionError("x" * (1 << 20))


def test_a_large_failure_is_reported_as_a_failure() -> None:
    """Report the child's assertion even when its result exceeds pipe capacity.

    The parent must read from the pipe while the child is still running.
    Otherwise the child would block trying to write the rest of its result.
    """
    # pytest.fail() raises a pytest outcome derived from BaseException.
    with pytest.raises(BaseException, match="AssertionError"):
        _fails_loudly()
