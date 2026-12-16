# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Spawn local procs for the real-spawn witnesses in ``test_peer_policy.py``.

Each command runs one scenario in this process, which is both the controller
and the host. It exits with status 0 only if the scenario's parent-side checks
pass. The controller has a policy only when the test gives it one. Each child
gets its policy settings through its own bootstrap command. Every process of
a run carries the test's run mark in its environment, so the test can find
any this process leaves behind.
"""

import argparse
import os
import time
from pathlib import Path

import peer_policy_installers
from monarch._rust_bindings.monarch_hyperactor.host_mesh import BootstrapCommand
from monarch._rust_bindings.monarch_hyperactor.peer_policy import register_peer_policy
from monarch._src.actor.host_mesh import default_bootstrap_cmd, this_host
from monarch._src.actor.proc_mesh import ProcMesh
from monarch.actor import Actor, endpoint

POLICY = "MONARCH_TLS_PEER_POLICY"
REQUIRED = "HYPERACTOR_TLS_PEER_POLICY_REQUIRED"
# A child with both policy settings removed.
OFF: dict[str, str | None] = {POLICY: None, REQUIRED: None}
# The longest a spawn that should succeed may take to answer.
REPLY_TIMEOUT = 60.0
# The longest a failing spawn may take to report its failure.
FAILURE_TIMEOUT = 60.0


class Probe(Actor):
    @endpoint
    async def register(self) -> bool:
        """Try to register a policy. ``True`` means the proc had none."""
        return register_peer_policy(peer_policy_installers.admits)


def _spawn(name: str, cmd: BootstrapCommand) -> ProcMesh:
    return this_host().spawn_procs(
        per_host={"procs": 1}, name=name, bootstrap_command=cmd
    )


def _child(env: dict[str, str | None]) -> BootstrapCommand:
    """The default command, with ``env`` applied to the child only."""
    return default_bootstrap_cmd().with_env(env)


def _register(procs: ProcMesh) -> bool:
    probe = procs.spawn("probe", Probe)
    return probe.register.call_one().get(timeout=REPLY_TIMEOUT)


def _stop(procs: ProcMesh) -> None:
    procs.stop().get(timeout=REPLY_TIMEOUT)


def _control() -> None:
    """Show the controller can spawn a proc without a policy (PI-4)."""
    control = _spawn("control", _child(OFF))
    assert _register(control), "a child with both settings off registers nothing"
    _stop(control)


def _failed_spawn(name: str, cmd: BootstrapCommand) -> tuple[float, str]:
    """Spawn a child that must fail, and return how long that took and why."""
    started = time.monotonic()
    procs = _spawn(name, cmd)
    try:
        procs.initialized.get(timeout=FAILURE_TIMEOUT)
    except ValueError as e:
        # Monarch raises a proc creation failure as ValueError.
        return time.monotonic() - started, str(e)
    raise AssertionError(f"the {name} spawn became ready")


def startup() -> None:
    """PI-1, PI-4 and PI-5: a named installer runs before actor code."""
    _control()
    named = _spawn("named", _child({POLICY: "peer_policy_installers:returns_admits"}))
    assert not _register(named), "bootstrap registered the policy before actors ran"
    _stop(named)


def prompt_failure(case: str) -> None:
    """PI-2, PI-3 and PI-5: a child without its policy fails its spawn."""
    _control()
    env: dict[str, str | None] = (
        {POLICY: "peer_policy_installers:raises"}
        if case == "raises"
        else {POLICY: None, REQUIRED: "1"}
    )
    elapsed, error = _failed_spawn("failing", _child(env))
    print(f"spawn failed after {elapsed:.1f} s: {error}", flush=True)
    assert "exit_code: 1" in error, "the parent sees the child exit with status 1"
    assert elapsed < 15, "the failure arrives well before both spawn deadlines"
    _control()


def slow() -> None:
    """PI-5: a slow install ends in a readiness timeout, and the host kills it."""
    _control()
    started_file = Path(os.environ["PEER_POLICY_TEST_STARTED"])
    elapsed, error = _failed_spawn(
        "slow", _child({POLICY: "peer_policy_installers:sleeps"})
    )
    print(f"spawn failed after {elapsed:.1f} s: {error}", flush=True)
    assert "failed to configure process: Timeout" in error, (
        "the host reported a readiness timeout"
    )
    assert started_file.exists(), "the child's install began"
    pid = int(started_file.read_text())
    host_wait = float(os.environ["PEER_POLICY_TEST_HOST_WAIT"])
    assert elapsed >= host_wait, "readiness never arrived before the host gave up"
    deadline = time.monotonic() + 30
    while Path(f"/proc/{pid}").exists() and _state(pid) != "Z":
        assert time.monotonic() < deadline, "the host killed the slow child"
        time.sleep(0.1)
    _control()


def explicit_env() -> None:
    """PI-4 and PI-5: a child applies its own environment, not the host's.

    This process runs with a policy and the required flag on. The child's
    command starts from an empty environment and leaves both settings out.
    """
    inherited = _spawn("inherited", default_bootstrap_cmd())
    assert not _register(inherited), "an inheriting child installs the host's policy"
    _stop(inherited)
    cmd = default_bootstrap_cmd()
    env = {k: v for k, v in os.environ.items() if k not in (POLICY, REQUIRED)}
    explicit = cmd.with_env(env).with_env(cmd.env)
    explicit.inherit_env = False
    child = _spawn("explicit", explicit)
    assert _register(child), "the child installed nothing"
    _stop(child)


def _await_file(started_file: Path) -> None:
    deadline = time.monotonic() + REPLY_TIMEOUT
    while not started_file.exists():
        assert time.monotonic() < deadline, "the child reported its start"
        time.sleep(0.1)


def hang() -> None:
    """Leave a child blocked in its installer and wait to be killed.

    The child hasn't reached native bootstrap, so it has no parent-death
    signal: only the test's cleanup can end it.
    """
    _spawn("hung", _child({POLICY: "peer_policy_installers:sleeps"}))
    _await_file(Path(os.environ["PEER_POLICY_TEST_STARTED"]))
    print("ready", flush=True)
    time.sleep(3600)


def held() -> None:
    """Leave a child held in a shell before its bootstrap and wait to be killed.

    The shell records its PID in the file ``PEER_POLICY_TEST_STARTED`` names.
    """
    cmd = default_bootstrap_cmd()
    _spawn(
        "held",
        BootstrapCommand(
            "/bin/sh",
            None,
            [
                "-c",
                'echo $$ > "$PEER_POLICY_TEST_STARTED" && while :; do sleep 1; done',
            ],
            cmd.env,
            cmd.inherit_env,
        ),
    )
    _await_file(Path(os.environ["PEER_POLICY_TEST_STARTED"]))
    print("ready", flush=True)
    time.sleep(3600)


def orphan() -> None:
    """Start a child that is still installing when the test kills this host.

    The child's installer returns only once the test releases it. The child
    then sends its readiness callback to this dead host, which fails within
    its message delivery timeout.
    """
    _spawn(
        "orphan",
        _child(
            {
                POLICY: "peer_policy_installers:waits_for_release",
                "HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT": os.environ[
                    "PEER_POLICY_TEST_DELIVERY_TIMEOUT"
                ],
            }
        ),
    )
    _await_file(Path(os.environ["PEER_POLICY_TEST_STARTED"]))
    print("installing", flush=True)
    time.sleep(3600)


def _state(pid: int) -> str:
    """Return the state letter from ``/proc/<pid>/stat``, or "" if gone."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return ""
    return stat.rsplit(")", 1)[1].split()[0]


def main() -> None:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("startup")
    failure = commands.add_parser("prompt-failure")
    failure.add_argument("case", choices=["raises", "required"])
    commands.add_parser("slow")
    commands.add_parser("explicit-env")
    commands.add_parser("hang")
    commands.add_parser("held")
    commands.add_parser("orphan")
    args = parser.parse_args()
    match args.command:
        case "startup":
            startup()
        case "prompt-failure":
            prompt_failure(args.case)
        case "slow":
            slow()
        case "explicit-env":
            explicit_env()
        case "hang":
            hang()
        case "held":
            held()
        case "orphan":
            orphan()


if __name__ == "__main__":
    main()
