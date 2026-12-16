# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.


from __future__ import annotations

import asyncio
import math
import random
import unittest
from collections import Counter
from typing import cast
from unittest.mock import patch

import pytest
from monarch._src.actor.mock import get_actor_class
from monarch._src.job.process import ProcessJob
from monarch.actor import (
    Actor,
    concurrent_endpoint,
    context,
    endpoint,
    fault_injection,
    HostMesh,
    MeshFailure,
    ProcMesh,
)
from monarch.actor.fault_injection import (
    _roll_generator,
    ActorFailurePolicy,
    FailureDistribution,
    inject_actor_failures,
)
from scoped_state import scoped_state


class _FailureTargetActor(Actor):
    @endpoint
    async def ping(self) -> str:
        return "alive"

    @endpoint
    async def fail_unexpectedly(self) -> None:
        context().actor_instance.abort("unexpected test failure")


class _SyncFailureTargetActor(Actor):
    @endpoint
    def ping(self) -> str:
        return "alive"


class _NestedSpawnerActor(Actor):
    def __init__(self, hosts: HostMesh) -> None:
        self.hosts = hosts
        self.target_procs: ProcMesh | None = None
        self.failure_report: str | None = None
        self.failure_reported = asyncio.Condition()
        self.failure_is_injected: bool | None = None

    @endpoint
    async def spawn_target(
        self, fail_unexpectedly: bool = False, sync_target: bool = False
    ) -> str:
        self.target_procs = self.hosts.spawn_procs(name="fault_target_proc")
        if sync_target:
            sync_target_mesh = self.target_procs.spawn(
                "fault_target", _SyncFailureTargetActor
            )
            return await sync_target_mesh.ping.call_one()

        target = self.target_procs.spawn("fault_target", _FailureTargetActor)

        result = await target.ping.call_one()

        if fail_unexpectedly:
            await target.fail_unexpectedly.call_one()

        return result

    @concurrent_endpoint
    async def wait_for_failure(self) -> tuple[str, bool]:
        async with asyncio.timeout(10.0):
            async with self.failure_reported:
                await self.failure_reported.wait_for(
                    lambda: self.failure_report is not None
                    and self.failure_is_injected is not None
                )
                report = self.failure_report
                is_injected = self.failure_is_injected

        if report is None or is_injected is None:
            raise RuntimeError("failure condition completed without a report")

        return report, is_injected

    async def __supervise__(self, failure: MeshFailure) -> bool:
        async with self.failure_reported:
            self.failure_report = failure.report()
            self.failure_is_injected = failure.is_injected
            self.failure_reported.notify_all()

        return True


def _first_rolls(generator: random.Random) -> list[float]:
    return [generator.random() for _ in range(5)]


class RollGeneratorTest(unittest.TestCase):
    def test_same_seed_repeats_rolls_in_a_fresh_process(self) -> None:
        with patch.object(fault_injection, "_incarnations", Counter()):
            first_run = _first_rolls(_roll_generator(7, _FailureTargetActor, 0))
        with patch.object(fault_injection, "_incarnations", Counter()):
            second_run = _first_rolls(_roll_generator(7, _FailureTargetActor, 0))

        self.assertEqual(first_run, second_run)

    def test_replacements_ranks_and_seeds_draw_different_rolls(self) -> None:
        with patch.object(fault_injection, "_incarnations", Counter()):
            original = _first_rolls(_roll_generator(7, _FailureTargetActor, 0))
            replacement = _first_rolls(_roll_generator(7, _FailureTargetActor, 0))
            other_rank = _first_rolls(_roll_generator(7, _FailureTargetActor, 1))
        with patch.object(fault_injection, "_incarnations", Counter()):
            other_seed = _first_rolls(_roll_generator(8, _FailureTargetActor, 0))

        self.assertNotEqual(original, replacement)
        self.assertNotEqual(original, other_rank)
        self.assertNotEqual(original, other_seed)

    def test_injection_context_yields_the_seed_in_use(self) -> None:
        with inject_actor_failures({}, seed=7) as seed:
            self.assertEqual(seed, 7)
        with inject_actor_failures({}) as generated_seed:
            self.assertIsInstance(generated_seed, int)


class _RecordingSupervisor(Actor):
    def __init__(self) -> None:
        self.handled_failures = 0

    def __supervise__(self, failure: MeshFailure) -> bool:
        self.handled_failures += 1
        return True


class _TestFailure:
    def __init__(self, is_injected: bool) -> None:
        self.is_injected = is_injected


class _OuterObserverActor(Actor):
    def __init__(self, hosts: HostMesh) -> None:
        self.hosts = hosts
        self.supervisor_procs: ProcMesh | None = None
        self.failure_report: str | None = None
        self.failure_is_injected: bool | None = None
        self.failure_reported = asyncio.Condition()

    @endpoint
    async def trigger_unexpected_failure(self) -> str:
        self.supervisor_procs = self.hosts.spawn_procs(name="supervisor_proc")
        supervisor = self.supervisor_procs.spawn(
            "supervisor",
            _NestedSpawnerActor,
            self.hosts,
        )
        return await supervisor.spawn_target.call_one(True)

    @concurrent_endpoint
    async def wait_for_failure(self) -> tuple[str, bool]:
        async with asyncio.timeout(10.0):
            async with self.failure_reported:
                await self.failure_reported.wait_for(
                    lambda: self.failure_report is not None
                    and self.failure_is_injected is not None
                )
                report = self.failure_report
                is_injected = self.failure_is_injected

        if report is None or is_injected is None:
            raise RuntimeError("failure condition completed without a report")
        return report, is_injected

    async def __supervise__(self, failure: MeshFailure) -> bool:
        async with self.failure_reported:
            self.failure_report = failure.report()
            self.failure_is_injected = failure.is_injected
            self.failure_reported.notify_all()

        return True


class SupervisorPolicyTest(unittest.TestCase):
    def test_supervisor_only_handles_injected_failures(self) -> None:
        with inject_actor_failures(
            {_FailureTargetActor: ActorFailurePolicy(math.inf)},
            supervisors=(_RecordingSupervisor,),
        ):
            supervisor_type = get_actor_class(_RecordingSupervisor)
            supervisor = cast(_RecordingSupervisor, supervisor_type())
            injected = cast(MeshFailure, _TestFailure(True))
            unexpected = cast(MeshFailure, _TestFailure(False))

            self.assertTrue(supervisor.__supervise__(injected))
            self.assertFalse(supervisor.__supervise__(unexpected))
            self.assertEqual(1, supervisor.handled_failures)


class FaultInjectionTest(unittest.TestCase):
    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_nested_process(self) -> None:
        with inject_actor_failures(
            {_FailureTargetActor: ActorFailurePolicy(0.2, FailureDistribution.FIXED)},
            supervisors=(_NestedSpawnerActor,),
        ):
            with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
                proc_mesh = state.hosts.spawn_procs(name="fault_owner_proc")
                owner = proc_mesh.spawn(
                    "fault_owner",
                    _NestedSpawnerActor,
                    state.hosts,
                )
                self.assertEqual("alive", owner.spawn_target.call_one().get())

                report, is_injected = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)
                self.assertTrue(is_injected)

    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_actor_spawned_from_earlier_process(self) -> None:
        with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
            proc_mesh = state.hosts.spawn_procs(name="fault_owner_proc")
            with inject_actor_failures(
                {
                    _FailureTargetActor: ActorFailurePolicy(
                        0.2, FailureDistribution.FIXED
                    )
                },
                supervisors=(_NestedSpawnerActor,),
            ):
                owner = proc_mesh.spawn(
                    "fault_owner",
                    _NestedSpawnerActor,
                    state.hosts,
                )
                self.assertEqual("alive", owner.spawn_target.call_one().get())

                report, is_injected = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)
                self.assertTrue(is_injected)

    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_sync_actor(self) -> None:
        with inject_actor_failures(
            {
                _SyncFailureTargetActor: ActorFailurePolicy(
                    0.2, FailureDistribution.FIXED
                )
            },
            supervisors=(_NestedSpawnerActor,),
        ):
            with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
                proc_mesh = state.hosts.spawn_procs(name="fault_owner_proc")
                owner = proc_mesh.spawn(
                    "fault_owner",
                    _NestedSpawnerActor,
                    state.hosts,
                )
                self.assertEqual(
                    "alive",
                    owner.spawn_target.call_one(sync_target=True).get(),
                )

                report, is_injected = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)
                self.assertTrue(is_injected)

    @pytest.mark.timeout(60)
    def test_supervisor_propagates_unexpected_failure(self) -> None:
        with inject_actor_failures(
            {_FailureTargetActor: ActorFailurePolicy(math.inf)},
            supervisors=(_NestedSpawnerActor,),
        ):
            with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
                proc_mesh = state.hosts.spawn_procs(name="outer_observer_proc")
                observer = proc_mesh.spawn(
                    "outer_observer",
                    _OuterObserverActor,
                    state.hosts,
                )
                self.assertEqual(
                    "alive",
                    observer.trigger_unexpected_failure.call_one().get(),
                )

                report, is_injected = observer.wait_for_failure.call_one().get()
                self.assertIn("unexpected test failure", report)
                self.assertFalse(is_injected)
