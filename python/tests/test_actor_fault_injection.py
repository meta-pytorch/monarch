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
from unittest.mock import patch

import pytest
from monarch._src.job.process import ProcessJob
from monarch.actor import (
    Actor,
    concurrent_endpoint,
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

    @endpoint
    async def spawn_target(self, sync_target: bool = False) -> str:
        self.target_procs = self.hosts.spawn_procs(name="fault_target_proc")
        if sync_target:
            sync_target_mesh = self.target_procs.spawn(
                "fault_target", _SyncFailureTargetActor
            )
            return await sync_target_mesh.ping.call_one()

        target = self.target_procs.spawn("fault_target", _FailureTargetActor)
        return await target.ping.call_one()

    @concurrent_endpoint
    async def wait_for_failure(self) -> str:
        async with asyncio.timeout(10.0):
            async with self.failure_reported:
                await self.failure_reported.wait_for(
                    lambda: self.failure_report is not None
                )

        if self.failure_report is None:
            raise RuntimeError("failure condition completed without a report")
        return self.failure_report

    async def __supervise__(self, failure: MeshFailure) -> bool:
        async with self.failure_reported:
            self.failure_report = failure.report()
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


class FaultInjectionTest(unittest.TestCase):
    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_nested_process(self) -> None:
        with inject_actor_failures(
            {_FailureTargetActor: ActorFailurePolicy(0.2, FailureDistribution.FIXED)}
        ):
            with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
                proc_mesh = state.hosts.spawn_procs(name="fault_owner_proc")
                owner = proc_mesh.spawn(
                    "fault_owner",
                    _NestedSpawnerActor,
                    state.hosts,
                )
                self.assertEqual("alive", owner.spawn_target.call_one().get())

                report = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)

    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_actor_spawned_from_earlier_process(self) -> None:
        with scoped_state(ProcessJob({"hosts": 1}), cached_path=None) as state:
            proc_mesh = state.hosts.spawn_procs(name="fault_owner_proc")
            with inject_actor_failures(
                {
                    _FailureTargetActor: ActorFailurePolicy(
                        0.2, FailureDistribution.FIXED
                    ),
                    _NestedSpawnerActor: ActorFailurePolicy(math.inf),
                }
            ):
                owner = proc_mesh.spawn(
                    "fault_owner",
                    _NestedSpawnerActor,
                    state.hosts,
                )
                self.assertEqual("alive", owner.spawn_target.call_one().get())

                report = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)

    @pytest.mark.timeout(60)
    def test_failure_timer_reaches_sync_actor(self) -> None:
        with inject_actor_failures(
            {
                _SyncFailureTargetActor: ActorFailurePolicy(
                    0.2, FailureDistribution.FIXED
                )
            }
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

                report = owner.wait_for_failure.call_one().get()
                self.assertIn("[monarch-injected]", report)
