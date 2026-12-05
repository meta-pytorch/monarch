# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Runs the Rust Alice, Relay, and Bob as three processes over Unix sockets.

This step has no VM. Each process uses `VsockDatagramSocket` with a
`vsock:unix:<path>` address, so the byte streams are ordinary Unix-domain stream
sockets. The carrier still frames and reconstructs datagrams, exchanges its
HELLO with each `node:` name, reuses connections, manages its queues, and shuts
down its tasks.

The later VM test uses the same carrier. Only the way it opens the byte stream
changes: a guest dials `vsock:native:<cid>:<port>`, and Firecracker delivers that
connection to a Unix socket on its host.
"""

import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path


_STOP_TIMEOUT = 10
_KILL_TIMEOUT = 5


def _binary() -> str:
    path = Path(os.environ["SEALED_POSTCARD"]).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"SEALED_POSTCARD={path} is not a built file")
    return str(path)


class _Role:
    def __init__(
        self,
        argv: list[str],
        *,
        env: dict[str, str],
        log: Path,
    ) -> None:
        self.log_path = log
        self._log = open(log, "w", encoding="utf-8")
        self._status: int | None = None
        self.process = subprocess.Popen(
            argv,
            env=env,
            start_new_session=True,
            stdout=self._log,
            stderr=self._log,
            text=True,
        )

    @property
    def pgid(self) -> int:
        return self.process.pid

    def wait(self, timeout: float) -> int:
        if self._status is not None:
            return self._status
        deadline = time.monotonic() + timeout
        flags = os.WEXITED | os.WNOHANG | os.WNOWAIT
        while os.waitid(os.P_PID, self.process.pid, flags) is None:
            if time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(self.process.args, timeout)
            time.sleep(0.01)
        # Keep the exited leader unreaped until `stop` has dealt with the whole
        # group. Its PID then cannot be reused for an unrelated process group.
        return self.stop()

    def _signal_group(self, sent: signal.Signals) -> None:
        try:
            os.killpg(self.pgid, sent)
        except ProcessLookupError:
            pass

    def _group_exists(self) -> bool:
        try:
            os.killpg(self.pgid, 0)
        except ProcessLookupError:
            return False
        return True

    def stop(self, first: signal.Signals = signal.SIGTERM) -> int:
        if self._status is not None:
            return self._status
        # The group may outlive its leader, so signal it even when the process
        # has already exited.
        self._signal_group(first)
        status = self.process.poll()
        if status is None:
            try:
                status = self.process.wait(timeout=_STOP_TIMEOUT)
            except subprocess.TimeoutExpired:
                pass

        if self._group_exists():
            self._signal_group(signal.SIGKILL)

        deadline = time.monotonic() + _KILL_TIMEOUT
        if status is None:
            remaining = max(0, deadline - time.monotonic())
            status = self.process.wait(timeout=remaining)
        while self._group_exists():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"process group {self.pgid} survived SIGKILL")
            time.sleep(0.01)
        assert status is not None
        self._status = status
        return status

    def output(self) -> str:
        self._log.flush()
        return self.log_path.read_text()

    def close(self) -> None:
        self._log.close()


def _identity_env(path: Path) -> dict[str, str]:
    return {**os.environ, "SEALED_POSTCARD_IDENTITY": path.read_text()}


def _parse_pids(output: str) -> dict[str, str]:
    pids = dict(line.split() for line in output.splitlines())
    assert set(pids) == {"alice", "relay", "bob"}
    assert all(re.fullmatch(r"[0-9a-f]{32}", pid) for pid in pids.values())
    return pids


def _cleanup(roles: list[_Role], directory: Path) -> None:
    error: Exception | None = None
    for role in reversed(roles):
        try:
            role.stop()
        except Exception as exc:
            if error is None:
                error = exc
        finally:
            role.close()
    if error is not None:
        raise RuntimeError(
            f"failed to stop every role; preserved run directory {directory}"
        ) from error
    shutil.rmtree(directory)


def test_sealed_postcard_as_three_processes() -> None:
    directory = Path(tempfile.mkdtemp(dir="/tmp", prefix="chr-procs-"))
    roles: list[_Role] = []
    try:
        identities = subprocess.run(
            [_binary(), "identities", "--out", str(directory / "ids")],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        pids = _parse_pids(identities.stdout)
        relay_path = directory / "r"

        relay = _Role(
            [_binary(), "relay", "--listen", f"vsock:unix:{relay_path}"],
            env=_identity_env(directory / "ids" / "relay.pem"),
            log=directory / "relay.log",
        )
        roles.append(relay)
        alice = _Role(
            [
                _binary(),
                "alice",
                "--parent-pid",
                pids["relay"],
                "--parent",
                f"vsock:unix:{relay_path}",
                "--bob-pid",
                pids["bob"],
            ],
            env=_identity_env(directory / "ids" / "alice.pem"),
            log=directory / "alice.log",
        )
        roles.append(alice)
        bob = _Role(
            [
                _binary(),
                "bob",
                "--parent-pid",
                pids["relay"],
                "--parent",
                f"vsock:unix:{relay_path}",
                "--alice-pid",
                pids["alice"],
            ],
            env=_identity_env(directory / "ids" / "bob.pem"),
            log=directory / "bob.log",
        )
        roles.append(bob)

        assert alice.wait(timeout=120) == 0, alice.output()
        assert bob.stop(first=signal.SIGINT) == 0, bob.output()
        assert "bob served 33 streams, all from alice: true" in bob.output()
        assert relay.stop(first=signal.SIGTERM) == 0, relay.output()
        # A Relay without a UDP carrier reports only its listen address. Every
        # line with the prefix counts, so an extra or malformed one fails.
        addresses = [
            line.removeprefix("relay address ")
            for line in relay.output().splitlines()
            if line.startswith("relay address ")
        ]
        assert addresses == [f"vsock:unix:{relay_path}"], relay.output()
    finally:
        _cleanup(roles, directory)


# A PID in the form Relay's `--parent-pid` accepts, so each case below fails
# for the reason it names rather than for a malformed PID.
_SOME_PID = "0123456789abcdef0123456789abcdef"
# A UDP address in the form Relay's `--parent` accepts.
_SOME_UDP_PARENT = "udp://127.0.0.1:5001"
# The error a Relay reports when its arguments parse and it reaches its
# identity. Relay reads its identity before it binds anything.
_PARSED = "SEALED_POSTCARD_IDENTITY is not set"
# clap's error for a flag that a given flag requires.
_MISSING = "the following required arguments were not provided:"


def test_relay_parses_udp_arguments_before_binding() -> None:
    """Relay accepts exactly the UDP argument sets it can use, before binding.

    A root needs only `--listen`, with or without `--udp`. `--parent-pid` and
    `--parent` come together, and they need `--udp`, the side Relay sends to
    its parent on. `--udp` binds a specific IP, also in canonical form, and
    `--parent` is a UDP address a peer can send to.

    Relay runs without `SEALED_POSTCARD_IDENTITY`, so a set it accepts exits
    non-zero at the identity, and a set it rejects exits non-zero with its own
    reason, read from the error before clap's usage text. Neither binds: no
    listener is left behind.
    """
    directory = Path(tempfile.mkdtemp(dir="/tmp", prefix="chr-relay-args-"))
    try:
        listen = directory / "r"
        env = {
            name: value
            for name, value in os.environ.items()
            if name != "SEALED_POSTCARD_IDENTITY"
        }
        parent = ["--parent-pid", _SOME_PID, "--parent", _SOME_UDP_PARENT]
        cases = [
            ([], [_PARSED]),
            (["--udp", "127.0.0.1:0"], [_PARSED]),
            (["--udp", "127.0.0.1:0", *parent], [_PARSED]),
            (parent, [_MISSING, "--udp <UDP>"]),
            (
                ["--udp", "127.0.0.1:0", "--parent-pid", _SOME_PID],
                [_MISSING, "--parent <PARENT>"],
            ),
            (
                ["--udp", "127.0.0.1:0", "--parent", _SOME_UDP_PARENT],
                [_MISSING, "--parent-pid <PARENT_PID>"],
            ),
            (["--udp", "0.0.0.0:0"], ["must name a specific IP"]),
            (["--udp", "[::ffff:0.0.0.0]:0"], ["must name a specific IP"]),
            (
                [
                    "--udp",
                    "127.0.0.1:0",
                    "--parent-pid",
                    _SOME_PID,
                    "--parent",
                    "udp://127.0.0.1:0",
                ],
                ["is not a peer endpoint"],
            ),
            (
                [
                    "--udp",
                    "127.0.0.1:0",
                    "--parent-pid",
                    "0" * 32,
                    "--parent",
                    _SOME_UDP_PARENT,
                ],
                ["reserved link-local parent PID"],
            ),
        ]
        for extra, reasons in cases:
            result = subprocess.run(
                [_binary(), "relay", "--listen", f"vsock:unix:{listen}", *extra],
                capture_output=True,
                env=env,
                text=True,
                timeout=30,
            )
            assert result.returncode != 0, (extra, result.stderr)
            error = result.stderr.split("Usage:")[0]
            assert all(reason in error for reason in reasons), (extra, result.stderr)
            if _PARSED not in reasons:
                assert _PARSED not in error, (extra, result.stderr)
            assert not listen.exists(), extra
    finally:
        shutil.rmtree(directory)


def test_alice_and_bob_reject_a_parent_that_is_not_their_host() -> None:
    """Alice and Bob check their parent before reading an identity or binding.

    A guest's vsock parent is its host: `vsock:native:2:<port>`, or a
    `vsock:unix:` path on one host. A `vsock:hybrid:` address is how a host
    dials a guest, another CID is not the host, and the link-local PID can't
    be a parent. Each exits non-zero with its own reason, so a missing
    identity or a bind failure can't satisfy the case.
    """
    env = {
        name: value
        for name, value in os.environ.items()
        if name != "SEALED_POSTCARD_IDENTITY"
    }
    cases = [
        (_SOME_PID, "vsock:hybrid:5000:/tmp/chr-v.sock", "how a host dials a guest"),
        (_SOME_PID, "vsock:native:3:5000", "is not the host"),
        ("0" * 32, "vsock:unix:/tmp/chr-r", "reserved link-local parent PID"),
    ]
    for role, peer in (("alice", "--bob-pid"), ("bob", "--alice-pid")):
        for parent_pid, parent, reason in cases:
            result = subprocess.run(
                [
                    _binary(),
                    role,
                    "--parent-pid",
                    parent_pid,
                    "--parent",
                    parent,
                    peer,
                    _SOME_PID,
                ],
                capture_output=True,
                env=env,
                text=True,
                timeout=30,
            )
            assert result.returncode != 0, (role, parent, result.stderr)
            assert reason in result.stderr, (role, parent, result.stderr)
            assert _PARSED not in result.stderr, (role, parent, result.stderr)


def _check_cleanup(script: str) -> None:
    directory = Path(tempfile.mkdtemp(dir="/tmp", prefix="chr-cleanup-"))
    role = _Role(
        [sys.executable, "-c", script],
        env=os.environ.copy(),
        log=directory / "stubborn.log",
    )
    try:
        deadline = time.monotonic() + 5
        while "ready" not in role.output():
            if time.monotonic() >= deadline:
                raise TimeoutError("stubborn process did not become ready")
            time.sleep(0.01)

        started = time.monotonic()
        role.stop()
        role.close()
        try:
            os.killpg(role.pgid, 0)
        except ProcessLookupError:
            pass
        else:
            raise AssertionError("process group survived cleanup")
        shutil.rmtree(directory)
        assert time.monotonic() - started < 20
        assert not directory.exists()
    finally:
        if role._status is None:
            role._signal_group(signal.SIGKILL)
            try:
                role.process.wait(timeout=_KILL_TIMEOUT)
            except subprocess.TimeoutExpired:
                pass
        role.close()
        shutil.rmtree(directory, ignore_errors=True)


def test_cleanup_reaps_every_process_in_the_group() -> None:
    _check_cleanup(
        "import signal, subprocess, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "subprocess.Popen(['/bin/sleep', '600']); "
        "print('ready', flush=True); time.sleep(600)"
    )
    _check_cleanup(
        "import subprocess; subprocess.Popen(['/bin/sleep', '600']); "
        "print('ready', flush=True)"
    )
    _check_cleanup(
        "import signal, subprocess, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "subprocess.Popen(['/bin/sleep', '600']); "
        "signal.signal(signal.SIGTERM, signal.SIG_DFL); "
        "print('ready', flush=True); time.sleep(600)"
    )
