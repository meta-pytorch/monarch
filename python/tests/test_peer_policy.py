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

Each test names the invariants it checks. PI-1 to PI-5 and PI-8 are defined
in ``monarch/_src/actor/peer_policy.py``, and PI-6 in
``monarch/_src/actor/bootstrap_main.py``.
"""

import asyncio
import importlib.resources
import os
import signal
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import isolate_in_subprocess as isolation
import peer_policy_installers
import pytest
from isolate_in_subprocess import isolate_in_subprocess
from monarch._rust_bindings.monarch_hyperactor import (
    bootstrap as native_bootstrap,
    host_mesh,
)
from monarch._rust_bindings.monarch_hyperactor.peer_policy import register_peer_policy
from monarch._rust_bindings.monarch_hyperactor.runtime import (
    _data_plane_shutdown_started,
)
from monarch._rust_bindings.monarch_hyperactor.testing import (
    _policy_runtime_built,
    _start_peer_policy_call,
)
from monarch._src.actor import actor_mesh, bootstrap, bootstrap_main, peer_policy
from monarch._src.actor.peer_policy import (
    ensure_peer_policy_installed,
    Failed,
    Installed,
    NoPolicy,
    NotStarted,
    peer_policy_state,
    PeerPolicyNotInstalled,
    register_peer_policy_from,
    Registered,
)

# One more than Tokio's semaphore can hold on a 64-bit target.
TOO_MANY_PENDING = str((2**64 - 1 >> 3) + 1)

# How long the parent waits for most test subprocesses to report back and exit.
TIMEOUT = 60.0


def _spec(installer: str) -> dict[str, str]:
    """Set the child process's installer to a function in the test fixture."""
    return {"MONARCH_TLS_PEER_POLICY": f"peer_policy_installers:{installer}"}


def _nothing_registered() -> bool:
    """Check whether the policy slot was empty by trying to fill it.

    On success, the test callback occupies the slot for the rest of this
    subprocess.
    """
    return register_peer_policy(peer_policy_installers.admits)


# PI-4
@isolate_in_subprocess(timeout=TIMEOUT)
def test_unset_variable_installs_nothing() -> None:
    # This case relies on the test runner leaving MONARCH_TLS_PEER_POLICY unset.
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 0
    assert _nothing_registered()


# PI-3
@isolate_in_subprocess(
    env={"HYPERACTOR_TLS_PEER_POLICY_REQUIRED": "1"}, timeout=TIMEOUT
)
def test_required_without_a_named_installer_fails() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
        ensure_peer_policy_installed()
    assert _nothing_registered()


# PI-1
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_installer_runs_once_and_its_policy_is_registered() -> None:
    ensure_peer_policy_installed()
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 1, "the installer ran once"
    assert not _nothing_registered(), "its policy is registered"
    assert not _policy_runtime_built(), "registering built no runtime"


# PI-2
@isolate_in_subprocess(env=_spec("returns_none"), timeout=TIMEOUT)
def test_installer_returning_none_fails() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="returned None"):
        ensure_peer_policy_installed()
    assert _nothing_registered()
    assert not _policy_runtime_built()


# PI-1, PI-2
@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_failing_installer_fails_every_call_and_is_not_retried() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="failed") as first:
        ensure_peer_policy_installed()
    assert isinstance(first.value.__cause__, RuntimeError)
    with pytest.raises(PeerPolicyNotInstalled) as second:
        ensure_peer_policy_installed()
    assert str(second.value) == str(first.value), "a later call raises the same failure"
    assert isinstance(second.value.__cause__, RuntimeError)
    # The first failure comes from setup itself; later ones come from the
    # record, so it takes two of those to show each is fresh.
    with pytest.raises(PeerPolicyNotInstalled) as third:
        ensure_peer_policy_installed()
    assert len({id(first.value), id(second.value), id(third.value)}) == 3, (
        "each call raises a fresh exception"
    )
    assert peer_policy_installers.calls == 1, "the installer wasn't retried"
    assert _nothing_registered()
    assert not _policy_runtime_built()


# PI-2
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_another_registered_policy_fails() -> None:
    assert register_peer_policy(peer_policy_installers.refuses)
    with pytest.raises(PeerPolicyNotInstalled, match="already registered"):
        ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 1


# PI-2
@isolate_in_subprocess(env=_spec("exits"), timeout=TIMEOUT)
def test_setup_interrupted_by_system_exit_fails_every_later_call() -> None:
    with pytest.raises(SystemExit):
        ensure_peer_policy_installed()
    with pytest.raises(PeerPolicyNotInstalled, match="interrupted") as later:
        ensure_peer_policy_installed()
    assert isinstance(later.value.__cause__, SystemExit)
    assert peer_policy_installers.calls == 1, "the installer wasn't retried"
    assert _nothing_registered()


# PI-2
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_setup_interrupted_before_the_installer_fails_every_later_call() -> None:
    with patch.object(peer_policy.os.environ, "get", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            ensure_peer_policy_installed()
    with pytest.raises(PeerPolicyNotInstalled, match="interrupted") as later:
        ensure_peer_policy_installed()
    assert isinstance(later.value.__cause__, KeyboardInterrupt)
    assert peer_policy_installers.calls == 0, "the installer never ran"
    assert _nothing_registered()


# PI-2
@isolate_in_subprocess(env=_spec("exits_unprintably"), timeout=TIMEOUT)
def test_unprintable_interruption_still_fails_every_later_call() -> None:
    with pytest.raises(peer_policy_installers.UnprintableExit):
        ensure_peer_policy_installed()
    with pytest.raises(PeerPolicyNotInstalled, match="interrupted") as later:
        ensure_peer_policy_installed()
    assert isinstance(later.value.__cause__, peer_policy_installers.UnprintableExit)
    assert peer_policy_installers.calls == 1


# PI-2
@isolate_in_subprocess(env=_spec("raises_unprintably"), timeout=TIMEOUT)
def test_unprintable_installer_failure_fails() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="Unprintable") as raised:
        ensure_peer_policy_installed()
    assert isinstance(raised.value.__cause__, peer_policy_installers.Unprintable)


# PI-2
@isolate_in_subprocess(timeout=TIMEOUT)
def test_failed_requirement_read_fails_every_later_call() -> None:
    reads = [RuntimeError("config unavailable"), {"tls_peer_policy_required": False}]
    with patch.object(peer_policy, "get_global_config", side_effect=reads):
        with pytest.raises(RuntimeError):
            ensure_peer_policy_installed()
        with pytest.raises(PeerPolicyNotInstalled, match="interrupted") as later:
            ensure_peer_policy_installed()
    assert isinstance(later.value.__cause__, RuntimeError)


# PI-2, PI-3
@isolate_in_subprocess(timeout=TIMEOUT)
def test_required_failure_stays_after_the_requirement_is_cleared() -> None:
    reads = [{"tls_peer_policy_required": True}, {"tls_peer_policy_required": False}]
    with patch.object(peer_policy, "get_global_config", side_effect=reads):
        with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
            ensure_peer_policy_installed()
        with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
            ensure_peer_policy_installed()


# PI-3
@isolate_in_subprocess(timeout=TIMEOUT)
def test_required_after_an_optional_startup_fails() -> None:
    ensure_peer_policy_installed()
    required = {"tls_peer_policy_required": True}
    with patch.object(peer_policy, "get_global_config", return_value=required):
        with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
            ensure_peer_policy_installed()


# PI-2
@isolate_in_subprocess(
    env={"MONARCH_TLS_PEER_POLICY": "no_such_module_for_peer_policy:installer"},
    timeout=TIMEOUT,
)
def test_installer_that_cannot_be_imported_fails() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="failed") as raised:
        ensure_peer_policy_installed()
    assert isinstance(raised.value.__cause__, ModuleNotFoundError)
    assert _nothing_registered()


# PI-2
@isolate_in_subprocess(env=_spec("returns_a_non_callable"), timeout=TIMEOUT)
def test_installer_returning_a_non_callable_fails() -> None:
    with pytest.raises(PeerPolicyNotInstalled, match="isn't callable"):
        ensure_peer_policy_installed()
    assert _nothing_registered()


# PI-2
@isolate_in_subprocess(
    env={
        **_spec("returns_admits"),
        "HYPERACTOR_TLS_PEER_POLICY_MAX_PENDING": TOO_MANY_PENDING,
    },
    timeout=TIMEOUT,
)
def test_cap_too_large_fails_and_builds_no_runtime() -> None:
    # With this limit still set, the registration probe would be refused too.
    # The Rust test test_registration_refused_for_a_large_cap_registers_nothing
    # checks that the policy slot stays empty (ADM-4 in
    # hyperactor/src/channel/admission.rs).
    with pytest.raises(
        PeerPolicyNotInstalled, match="couldn't be registered"
    ) as raised:
        ensure_peer_policy_installed()
    assert isinstance(raised.value.__cause__, ValueError)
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


# PI-5
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_worker_loop_installs_the_policy_before_starting() -> None:
    with patch.object(
        bootstrap, "_native_start_worker_loop_forever", side_effect=_stop_if_installed
    ):
        with pytest.raises(_Stop):
            bootstrap.start_worker_loop_forever(
                ca="trust_all_connections", address="tcp://127.0.0.1:0"
            )


# PI-5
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


# PI-5
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_client_installs_the_policy_before_bootstrapping() -> None:
    with patch.object(host_mesh, "bootstrap_host", side_effect=_stop_if_installed):
        with pytest.raises(_Stop):
            actor_mesh._init_client_context()


# ADM-6 in hyperactor/src/channel/admission.rs
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_a_protected_worker_refuses_to_serve_plain_tcp() -> None:
    with pytest.raises(ValueError, match="can't apply it"):
        bootstrap.start_worker_loop_forever(
            ca="trust_all_connections", address="tcp://127.0.0.1:0"
        ).get(timeout=30)


def _must_not_start(*args: object, **kwargs: object) -> None:
    raise AssertionError("native startup ran without the named policy")


# PI-2, PI-5
@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_worker_loop_does_not_start_without_its_policy() -> None:
    with patch.object(
        bootstrap, "_native_start_worker_loop_forever", side_effect=_must_not_start
    ):
        with pytest.raises(PeerPolicyNotInstalled):
            bootstrap.start_worker_loop_forever(
                ca="trust_all_connections", address="tcp://127.0.0.1:0"
            )


# PI-1, PI-2, PI-5
@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_client_does_not_start_without_its_policy() -> None:
    with patch.object(host_mesh, "bootstrap_host", side_effect=_must_not_start):
        with pytest.raises(PeerPolicyNotInstalled) as first:
            actor_mesh._init_client_context()
        with pytest.raises(PeerPolicyNotInstalled) as second:
            actor_mesh._init_client_context()
    assert str(second.value) == str(first.value), (
        "a later context() raises the same failure"
    )
    assert second.value is not first.value, "each call raises a fresh exception"
    assert peer_policy_installers.calls == 1, "the installer wasn't retried"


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


class _WatchedLock:
    """A lock that records when a caller has to wait for it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.contended = threading.Event()

    def __enter__(self) -> None:
        if not self._lock.acquire(blocking=False):
            self.contended.set()
            self._lock.acquire()

    def __exit__(self, *exc: object) -> None:
        self._lock.release()


# PI-1
@isolate_in_subprocess(env=_spec("blocks_until_released"), timeout=TIMEOUT)
def test_concurrent_callers_wait_for_one_setup() -> None:
    lock = _WatchedLock()
    with patch.object(peer_policy, "_lock", lock):
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(ensure_peer_policy_installed)
            assert peer_policy_installers.entered.wait(10), "the first call is in setup"
            second = pool.submit(ensure_peer_policy_installed)
            assert lock.contended.wait(10), "the second call reached the setup guard"
            assert not second.done(), "the second call waits for the first setup"
            peer_policy_installers.released.set()
            first.result(timeout=10)
            second.result(timeout=10)
    assert peer_policy_installers.calls == 1, "the installer ran once"
    assert not _nothing_registered()


# PI-8
@isolate_in_subprocess(timeout=TIMEOUT)
def test_state_reports_no_policy_after_setup_with_none_named() -> None:
    assert peer_policy_state() == NotStarted()
    ensure_peer_policy_installed()
    assert peer_policy_state() == NoPolicy()


# PI-8
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_state_reports_the_installer_read_at_setup() -> None:
    ensure_peer_policy_installed()
    os.environ["MONARCH_TLS_PEER_POLICY"] = "peer_policy_installers:raises"
    assert peer_policy_state() == Installed("peer_policy_installers:returns_admits")


# PI-8
@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_state_reports_a_failed_setup() -> None:
    with pytest.raises(PeerPolicyNotInstalled) as failure:
        ensure_peer_policy_installed()
    assert peer_policy_state() == Failed(str(failure.value))


# PI-1, PI-3, PI-8
@isolate_in_subprocess(
    env={
        "HYPERACTOR_TLS_PEER_POLICY_REQUIRED": "1",
        **_spec("returns_admits"),
    },
    timeout=TIMEOUT,
)
def test_a_registered_policy_is_setups_result() -> None:
    register_peer_policy_from("the door", peer_policy_installers.admits)
    ensure_peer_policy_installed()
    assert peer_policy_installers.calls == 0, "no installer runs after it"
    assert peer_policy_state() == Registered("the door")
    assert not _nothing_registered()


# PI-8
@isolate_in_subprocess(timeout=TIMEOUT)
def test_registration_after_setup_raises() -> None:
    ensure_peer_policy_installed()
    with pytest.raises(PeerPolicyNotInstalled, match="has already run"):
        register_peer_policy_from("the door", peer_policy_installers.admits)
    assert peer_policy_state() == NoPolicy()
    assert _nothing_registered()


# PI-8
@isolate_in_subprocess(timeout=TIMEOUT)
def test_registration_over_another_policy_raises() -> None:
    assert register_peer_policy(peer_policy_installers.admits)
    with pytest.raises(PeerPolicyNotInstalled, match="already registered"):
        register_peer_policy_from("the door", peer_policy_installers.refuses)
    assert peer_policy_state() == NotStarted()


# PI-8
@isolate_in_subprocess(env=_spec("blocks_until_released"), timeout=TIMEOUT)
def test_state_waits_for_a_setup_in_progress() -> None:
    lock = _WatchedLock()
    with patch.object(peer_policy, "_lock", lock):
        with ThreadPoolExecutor(max_workers=2) as pool:
            setup = pool.submit(ensure_peer_policy_installed)
            assert peer_policy_installers.entered.wait(10), "setup is in progress"
            state = pool.submit(peer_policy_state)
            assert lock.contended.wait(10), "the state read reached the lock"
            assert not state.done(), "the state read waits for setup"
            peer_policy_installers.released.set()
            setup.result(timeout=10)
            assert state.result(timeout=10) == Installed(
                "peer_policy_installers:blocks_until_released"
            )


# PI-1, PI-5, PI-6
@isolate_in_subprocess(env=_spec("returns_admits"), timeout=TIMEOUT)
def test_proc_bootstrap_installs_the_policy_before_native_startup() -> None:
    assert bootstrap_main.PEER_POLICY_BOOTSTRAP is True
    with patch.object(
        native_bootstrap, "bootstrap_main", side_effect=_stop_if_installed
    ):
        with pytest.raises(_Stop):
            asyncio.run(bootstrap_main.main())
    assert peer_policy_installers.calls == 1
    assert not _nothing_registered(), "the policy is registered"


# PI-2, PI-5
@isolate_in_subprocess(env=_spec("raises"), timeout=TIMEOUT)
def test_proc_bootstrap_stops_before_native_startup_when_the_installer_fails() -> None:
    with patch.object(native_bootstrap, "bootstrap_main", side_effect=_must_not_start):
        with pytest.raises(PeerPolicyNotInstalled, match="RuntimeError") as first:
            asyncio.run(bootstrap_main.main())
    with pytest.raises(PeerPolicyNotInstalled) as later:
        ensure_peer_policy_installed()
    assert str(later.value) == str(first.value), "the failure is kept"
    assert peer_policy_installers.calls == 1


# PI-3, PI-5
@isolate_in_subprocess(
    env={"HYPERACTOR_TLS_PEER_POLICY_REQUIRED": "1"}, timeout=TIMEOUT
)
def test_proc_bootstrap_stops_before_native_startup_when_required() -> None:
    with patch.object(native_bootstrap, "bootstrap_main", side_effect=_must_not_start):
        with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
            asyncio.run(bootstrap_main.main())
    with pytest.raises(PeerPolicyNotInstalled, match="names no installer"):
        ensure_peer_policy_installed()


def _off_path_reaches_native_startup() -> None:
    with patch.object(native_bootstrap, "bootstrap_main", side_effect=_Stop):
        with pytest.raises(_Stop):
            asyncio.run(bootstrap_main.main())
    assert peer_policy_installers.calls == 0
    assert not _policy_runtime_built()
    assert _nothing_registered()


# PI-4, PI-5
@isolate_in_subprocess(timeout=TIMEOUT)
def test_proc_bootstrap_off_path_reaches_native_startup() -> None:
    _off_path_reaches_native_startup()


# PI-4, PI-5
@isolate_in_subprocess(
    env={"HYPERACTOR_TLS_PEER_POLICY_REQUIRED": "false"}, timeout=TIMEOUT
)
def test_proc_bootstrap_with_required_off_reaches_native_startup() -> None:
    _off_path_reaches_native_startup()


# The longest a probe run may take, including its spawns.
PROBE_TIMEOUT = 150.0
# The longest the probe may take to report that a child is installing.
INSTALLING_TIMEOUT = 90.0
# The longest cleanup may take to kill the probe and its children.
CLEANUP_TIMEOUT = 30.0
# Child output goes to the probe's own stderr, nowhere else.
_INHERITED_STDIO = {
    "HYPERACTOR_MESH_ENABLE_LOG_FORWARDING": "0",
    "HYPERACTOR_MESH_ENABLE_FILE_CAPTURE": "0",
    "HYPERACTOR_MESH_TAIL_LOG_LINES": "0",
}
_POLICY_VARIABLES = ("MONARCH_TLS_PEER_POLICY", "HYPERACTOR_TLS_PEER_POLICY_REQUIRED")


# Every process of one probe run carries this variable, set to a value unique
# to the run.
_RUN_MARK = "PEER_POLICY_PROBE_RUN"


def _running(pid: int) -> bool:
    """Whether ``pid`` is a live process, not exited or a zombie."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


def _carries(pid: int, mark: bytes) -> bool:
    """Whether live process ``pid`` has ``mark`` in its environment.

    A zombie's environment reads as empty, so it never carries the mark.
    """
    try:
        environ = Path(f"/proc/{pid}/environ").read_bytes()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return False
    return mark in environ.split(b"\0")


class _Probe:
    """A ``peer_policy_spawn_probe`` run and every process it starts.

    Every process of the run inherits two things. One is a mark in its
    environment, unique to the run, which cleanup uses to find and kill it.
    The other is the write end of a pipe. The pipe's read end reaches EOF
    only once every process holding the write end has exited, and unlike the
    environment, that holds across fork and exec. Cleanup finishes only when
    the pipe is at EOF and no marked process is left.
    """

    def __init__(self, tmp_path: Path) -> None:
        self.stdout = tmp_path / "stdout"
        self.stderr = tmp_path / "stderr"
        self._run = uuid.uuid4().hex
        self._mark = f"{_RUN_MARK}={self._run}".encode()
        self._held = -1
        # Called each time cleanup finds the run still alive and retries.
        self.on_retry: Callable[[], None] | None = None

    def start(self, command: list[str], env: dict[str, str]) -> subprocess.Popen[bytes]:
        """Start the probe in its own session.

        The controller starts with no policy settings unless ``env`` adds
        them.
        """
        probe = importlib.resources.files("monarch.python.tests").joinpath(
            "peer_policy_spawn_probe"
        )
        probe_env = {k: v for k, v in os.environ.items() if k not in _POLICY_VARIABLES}
        probe_env.update({_RUN_MARK: self._run, **_INHERITED_STDIO, **env})
        write = self.open_pipe()
        try:
            with self.stdout.open("w") as out, self.stderr.open("w") as err:
                return subprocess.Popen(
                    [str(probe), *command],
                    stdout=out,
                    stderr=err,
                    env=probe_env,
                    start_new_session=True,
                    pass_fds=(write,),
                )
        except BaseException:
            self._close_pipe()
            raise
        finally:
            os.close(write)

    def open_pipe(self) -> int:
        """Open the run's pipe, keep its read end, and return its write end."""
        self._held, write = os.pipe()
        try:
            os.set_blocking(self._held, False)
        except BaseException:
            os.close(write)
            self._close_pipe()
            raise
        return write

    def _close_pipe(self) -> None:
        if self._held >= 0:
            os.close(self._held)
            self._held = -1

    def run(self, command: list[str], env: dict[str, str], timeout: float) -> int:
        """Run the probe and require every process of the run to exit.

        Whatever ends the wait, a timeout included, kills the run and
        re-raises. If the probe exits, its processes get a bounded wait to
        exit too. Any still running then are killed, and the test fails.
        """
        proc = self.start(command, env)
        try:
            code = proc.wait(timeout=timeout)
            exited = self._await_exit()
        except BaseException:
            self.kill(proc)
            raise
        if not exited:
            self.kill(proc)
            raise AssertionError(f"the run outlived the probe\n{self.failure()}")
        self._close_pipe()
        return code

    def marked(self) -> list[int]:
        """The processes of this run whose environment can be read."""
        return [
            int(entry.name)
            for entry in Path("/proc").iterdir()
            if entry.name.isdigit() and _carries(int(entry.name), self._mark)
        ]

    def alive(self) -> bool:
        """Whether any process of this run is still running."""
        try:
            closed = os.read(self._held, 1) == b""
        except BlockingIOError:
            closed = False
        return not closed or bool(self.marked())

    def kill(self, proc: subprocess.Popen[bytes]) -> None:
        """Kill every process of the run and reap the probe.

        Each kill goes through a pidfd, after rechecking the mark on the
        process the pidfd holds, so it can't reach a process that reused an
        ID. A process in the middle of an exec shows no environment, so the
        loop continues until the pipe is at EOF. Fail if any process of the
        run is still alive at the deadline.
        """
        deadline = time.monotonic() + CLEANUP_TIMEOUT
        try:
            while True:
                for pid in self.marked():
                    try:
                        pidfd = os.pidfd_open(pid)
                    except ProcessLookupError:
                        continue
                    try:
                        if _carries(pid, self._mark):
                            signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    finally:
                        os.close(pidfd)
                if proc.poll() is not None and not self.alive():
                    return
                assert time.monotonic() < deadline, "the run survived the kill"
                if self.on_retry is not None:
                    self.on_retry()
                time.sleep(0.05)
        finally:
            self._close_pipe()

    def _await_exit(self) -> bool:
        deadline = time.monotonic() + CLEANUP_TIMEOUT
        while self.alive():
            if time.monotonic() > deadline:
                return False
            time.sleep(0.1)
        return True

    def wait_for_output(self, text: str, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while text not in self.stdout.read_text():
            assert time.monotonic() < deadline, self.failure()
            time.sleep(0.1)

    def failure(self) -> str:
        return f"stdout:\n{self.stdout.read_text()}\nstderr:\n{self.stderr.read_text()}"


# oss_skip: these drive the Buck-provided `peer_policy_spawn_probe` resource,
# which the OSS layout doesn't have.
@pytest.mark.oss_skip
def test_spawned_proc_installs_its_named_policy(tmp_path: Path) -> None:
    """PI-1, PI-4 and PI-5 through a real spawn."""
    probe = _Probe(tmp_path)
    assert probe.run(["startup"], {}, PROBE_TIMEOUT) == 0, probe.failure()


@pytest.mark.oss_skip
@pytest.mark.parametrize(
    "case, reason",
    [("raises", "failed with RuntimeError"), ("required", "names no installer")],
)
def test_spawned_proc_without_its_policy_fails_its_spawn(
    tmp_path: Path, case: str, reason: str
) -> None:
    """PI-2, PI-3 and PI-5 through a real spawn.

    The probe checks the parent's spawn failure. The child's own diagnostic
    reaches the probe's stderr, checked here after every process has exited.
    """
    probe = _Probe(tmp_path)
    assert probe.run(["prompt-failure", case], {}, PROBE_TIMEOUT) == 0, probe.failure()
    stderr = probe.stderr.read_text()
    assert "PeerPolicyNotInstalled" in stderr, probe.failure()
    assert reason in stderr, probe.failure()


@pytest.mark.oss_skip
def test_slow_spawned_proc_install_ends_in_a_readiness_timeout(
    tmp_path: Path,
) -> None:
    """PI-5: a slow install fails closed when the host's readiness wait ends.

    The host's wait is shorter than the client's idle wait, and the child's
    installer sleeps past both.
    """
    probe = _Probe(tmp_path)
    env = {
        "HYPERACTOR_HOST_SPAWN_READY_TIMEOUT": "8s",
        "HYPERACTOR_MESH_PROC_SPAWN_MAX_IDLE": "12s",
        "PEER_POLICY_TEST_HOST_WAIT": "8",
        "PEER_POLICY_TEST_STARTED": str(tmp_path / "started"),
    }
    assert probe.run(["slow"], env, PROBE_TIMEOUT) == 0, probe.failure()


@pytest.mark.oss_skip
def test_spawned_proc_applies_its_own_environment(tmp_path: Path) -> None:
    """PI-4 and PI-5: a child that doesn't inherit the host's policy has none."""
    probe = _Probe(tmp_path)
    env = {
        **_spec("returns_admits"),
        "HYPERACTOR_TLS_PEER_POLICY_REQUIRED": "1",
    }
    assert probe.run(["explicit-env"], env, PROBE_TIMEOUT) == 0, probe.failure()


@pytest.mark.oss_skip
def test_child_exits_when_its_host_dies_during_setup(tmp_path: Path) -> None:
    """PI-7: once setup returns, a child whose host died meanwhile exits.

    Nothing signals the child while it installs: it arms its parent-death
    signal only in native bootstrap. The test kills the host while the
    child's installer is held, then releases it. Native bootstrap's readiness
    callback to the dead host fails, at the latest when the child's 5 s
    delivery timeout ends, and ``bootstrap_main()`` raises ``RuntimeError``.
    """
    probe = _Probe(tmp_path)
    started = tmp_path / "started"
    release = tmp_path / "release"
    returned = tmp_path / "returned"
    env = {
        "PEER_POLICY_TEST_STARTED": str(started),
        "PEER_POLICY_TEST_RELEASE": str(release),
        "PEER_POLICY_TEST_RETURNED": str(returned),
        "PEER_POLICY_TEST_DELIVERY_TIMEOUT": "5s",
    }
    proc = probe.start(["orphan"], env)
    try:
        probe.wait_for_output("installing", INSTALLING_TIMEOUT)
        child = int(started.read_text())
        proc.kill()
        proc.wait(timeout=CLEANUP_TIMEOUT)
        assert _running(child), "the child outlived its host"
        assert not returned.exists(), "the child was still installing"
        release.touch()
        released = time.monotonic()
        # The 5 s delivery timeout, Python's exit, and margin.
        while _running(child):
            assert time.monotonic() - released < 20, probe.failure()
            time.sleep(0.1)
        assert returned.exists(), "setup returned after the host died"
        stderr = probe.stderr.read_text()
        assert "exit_code = await bootstrap_main()" in stderr, probe.failure()
        assert "RuntimeError: channel closed" in stderr, probe.failure()
    finally:
        probe.kill(proc)


@pytest.mark.oss_skip
def test_probe_timeout_kills_the_probe_and_its_children(tmp_path: Path) -> None:
    """The harness's timeout path kills the probe and every child it recorded.

    The child is still in its installer, before native bootstrap arms its
    parent-death signal, and the host has no readiness deadline. Only the
    harness can end it.
    """
    probe = _Probe(tmp_path)
    env = {
        "HYPERACTOR_HOST_SPAWN_READY_TIMEOUT": "0s",
        "PEER_POLICY_TEST_STARTED": str(tmp_path / "started"),
    }
    with pytest.raises(subprocess.TimeoutExpired):
        probe.run(["hang"], env, 30.0)
    assert "ready" in probe.stdout.read_text(), probe.failure()
    child = int((tmp_path / "started").read_text())
    assert not _running(child), "the harness killed the installing child"
    assert probe.marked() == [], "nothing of the run is left"


@pytest.mark.oss_skip
def test_probe_timeout_kills_a_child_before_its_bootstrap(tmp_path: Path) -> None:
    """The harness's timeout path reaches a child that hasn't started bootstrap.

    The child's command holds it in a shell before the bootstrap would run,
    and the host has no readiness deadline.
    """
    probe = _Probe(tmp_path)
    env = {
        "HYPERACTOR_HOST_SPAWN_READY_TIMEOUT": "0s",
        "PEER_POLICY_TEST_STARTED": str(tmp_path / "started"),
    }
    with pytest.raises(subprocess.TimeoutExpired):
        probe.run(["held"], env, 30.0)
    assert "ready" in probe.stdout.read_text(), probe.failure()
    child = int((tmp_path / "started").read_text())
    assert not _running(child), "the harness killed the held child"
    assert probe.marked() == [], "nothing of the run is left"


# oss_skip: the harness this checks runs only with the Buck-provided probe.
@pytest.mark.oss_skip
def test_cleanup_waits_for_a_pipe_holder_it_cannot_see(tmp_path: Path) -> None:
    """The harness keeps cleaning up while the run's pipe has a writer.

    The writer here carries no mark, as a process does while its exec is
    still replacing its environment. It closes only on cleanup's first
    retry, so cleanup that didn't wait for the pipe would never retry.
    """
    probe = _Probe(tmp_path)
    write = probe.open_pipe()
    retries = 0

    def release() -> None:
        nonlocal retries, write
        retries += 1
        if write >= 0:
            os.close(write)
            write = -1

    probe.on_retry = release
    try:
        finished = subprocess.Popen(["true"])
        finished.wait()
        assert probe.marked() == []
        assert probe.alive(), "a writer keeps the run alive"
        probe.kill(finished)
        assert retries == 1, "cleanup retried once, until the writer closed"
    finally:
        if write >= 0:
            os.close(write)
        probe._close_pipe()
