# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Real replay actor resizing and learner-owned RDMA sampling on one CPU host."""

from __future__ import annotations

import asyncio
import struct
import tempfile
import unittest
from functools import reduce
from typing import cast, TYPE_CHECKING

from monarch.actor import Accumulator, endpoint, this_host
from monarch.config import configured
from self_play_rl.application.actors.mesh_rebind import MeshBinding, TrainingMeshes
from self_play_rl.application.actors.replay_buffer import ReplayActor, ReplayStatus
from self_play_rl.application.actors.self_play import (
    SelfPlayStatus,
    SelfPlayWorkerActor,
)
from self_play_rl.application.config import ReplayConfig, TrainingConfig
from self_play_rl.application.replay_data_loader import (
    ReplayDataLoader,
    ReplaySamplingState,
)
from self_play_rl.application.replay_pacing import ReplayPacingTracker
from self_play_rl.go.game import GoGame
from self_play_rl.mcts_py import (
    CompletedSelfPlayBatch,
    CompletedSelfPlayGame,
    MCTSBatchStats,
    MCTSConfig,
)
from self_play_rl.samples import (
    PackedTrainingBatch,
    SampleGame,
    SampleGameId,
    SampleInsertBatch,
)
from self_play_rl.samples.transport import SampleInsertExporter

if TYPE_CHECKING:
    from self_play_rl.application.actors.learner import LearnerActor


class _ReplayRoutingProbe(SelfPlayWorkerActor):
    """Run production delivery without generating games or allocating a network."""

    @endpoint
    async def send_games(self, episode_offset: int) -> tuple[int, ...]:
        """Send uneven per-host game counts and report this actor's local replay owners."""

        packed = PackedTrainingBatch(
            1,
            1,
            1,
            bytes((self._replay_host_index + 1,)),
            b"\x01",
            struct.pack("=f", 1),
            struct.pack("=f", 1),
        )
        batch = CompletedSelfPlayBatch(
            tuple(
                CompletedSelfPlayGame(packed, 0, episode_offset + episode)
                for episode in range(8 if self._replay_host_index == 0 else 80)
            ),
            0,
            MCTSBatchStats(),
        )
        await self._deliver_to_replay(batch)
        statuses = await self.replay_shards.status.call()

        return tuple(
            sorted(rank for status in statuses.values() for rank in status.actors)
        )


class ReplayPagesIntegrationTest(unittest.IsolatedAsyncioTestCase):
    """Verify actor startup, full-page recovery, resize, sampling, and shutdown."""

    def test_self_play_status_reduction(self) -> None:
        """Sum uneven worker counters before computing fractions and checkpoint range."""

        aggregate = SelfPlayStatus()
        aggregate.add(
            SelfPlayStatus(
                checkpoint_version_min=4,
                checkpoint_version_max=4,
                period_games=1,
                period_draw_games=1,
                period_inference_batches=1,
                period_inference_items=2,
            )
        )
        aggregate.add(
            SelfPlayStatus(
                checkpoint_version_min=7,
                checkpoint_version_max=7,
                period_games=9,
                period_positions=90,
                period_move_searches=100,
                period_inference_batches=3,
                period_inference_items=30,
            )
        )
        self.assertEqual(
            (aggregate.checkpoint_version_min, aggregate.checkpoint_version_max), (4, 7)
        )
        self.assertEqual(aggregate.period_positions, 90)
        self.assertEqual(aggregate.period_move_searches, 100)
        self.assertIn("period_draw_fraction=0.100", aggregate.format())
        self.assertIn(
            "period_mean_inference_batch=8.00",
            aggregate.format(),
            "Mean batch size should be 32 items over 4 summed batches",
        )
        self.assertEqual(SelfPlayStatus().period_games, 0)

    async def test_host_local_delivery_and_rebind_with_global_sampling(self) -> None:
        """Use two logical hosts on this machine to test real slices, delivery, and rebind."""

        with configured(
            rdma_disable_ibverbs=True,
            rdma_allow_tcp_fallback=True,
            stop_actor_timeout="5s",
            mesh_terminate_timeout="15s",
        ):
            async with asyncio.timeout(120):
                self_play_procs = this_host().spawn_procs(per_host={"rank": 2})
                owned = [self_play_procs]

                try:
                    self_play = None
                    loader = None

                    for generation, per_host in enumerate((2, 3)):
                        procs = this_host().spawn_procs(per_host={"rank": 2 * per_host})
                        owned.append(procs)
                        replay = (
                            procs.flatten("rank")
                            .split(
                                rank=("hosts", "replay_shard"),
                                hosts=2,
                            )
                            .spawn(
                                f"local_replay_{generation}",
                                ReplayActor,
                                ReplayConfig(capacity=1024, persist_pages=False),
                                "local",
                                2 * per_host,
                            )
                        )
                        await replay.initialized

                        if self_play is None:
                            self_play = (
                                self_play_procs.flatten("rank")
                                .split(rank=("hosts", "gpus"), hosts=2)
                                .spawn(
                                    "self_play_locality",
                                    _ReplayRoutingProbe,
                                    GoGame(5),
                                    replay,
                                    0,
                                    "local#self_play",
                                    device_type="cpu",
                                    config_for_iteration=TrainingConfig(
                                        checkpoint_dir="unused",
                                        mcts=MCTSConfig(max_active_games_per_worker=1),
                                    ).mcts_for_iteration,
                                )
                            )
                            await self_play.initialized
                        else:
                            meshes = TrainingMeshes(
                                MeshBinding(replay, generation),
                                MeshBinding(
                                    cast("LearnerActor", self_play), generation
                                ),
                                MeshBinding(self_play, generation),
                            )
                            await self_play.rebind_meshes.call(meshes)

                        routes = await self_play.send_games.call(generation * 8)
                        self.assertEqual(
                            list(routes.values()),
                            [
                                tuple(range(per_host)),
                                tuple(range(per_host, 2 * per_host)),
                            ],
                        )

                        for host in range(2):
                            statuses = await replay.slice(hosts=host).status.call()
                            self.assertEqual(
                                sum(s.games for s in statuses.values()),
                                8 if host == 0 else 80,
                            )

                        statuses = await replay.status.call()
                        observation = reduce(
                            ReplayStatus.add, statuses.values(), ReplayStatus()
                        ).observation()
                        reduced = await Accumulator(
                            replay.status, ReplayStatus(), ReplayStatus.add
                        ).accumulate()
                        self.assertEqual(reduced.observation(), observation)
                        self.assertEqual(
                            reduce(
                                ReplayStatus.add,
                                reversed(tuple(statuses.values())),
                                ReplayStatus(),
                            ).observation(),
                            observation,
                        )

                        with self.assertRaisesRegex(ValueError, "topology mismatch"):
                            reduce(
                                ReplayStatus.add,
                                tuple(statuses.values())[:-1],
                                ReplayStatus(),
                            ).observation()

                        with self.assertRaisesRegex(ValueError, "topology mismatch"):
                            reduce(
                                ReplayStatus.add,
                                tuple(statuses.values()) * 2,
                                ReplayStatus(),
                            ).observation()

                        self_play_status = await Accumulator(
                            self_play.status,
                            SelfPlayStatus(),
                            SelfPlayStatus.add,
                        ).accumulate()
                        self.assertEqual(self_play_status.period_games, 88)
                        self.assertEqual(self_play_status.period_positions, 88)

                        if loader is None:
                            loader = ReplayDataLoader(
                                replay,
                                generation,
                                ReplayConfig(sample_shards_per_batch=128),
                                128,
                                128,
                                None,
                                17,
                                (1, 1),
                            )
                        else:
                            await loader.rebind(replay, generation)

                        leader = ReplayDataLoader(
                            replay,
                            generation,
                            ReplayConfig(),
                            128,
                            128,
                            ReplayPacingTracker(None),
                            17,
                            (1, 1),
                        )
                        self.assertTrue(await leader._refresh_observation())
                        state = leader._sampling_state()
                        self.assertEqual(
                            state.available_actors,
                            tuple(
                                actor
                                for actor, count in enumerate(
                                    observation.resident_examples_by_actor
                                )
                                if count > 0
                            ),
                        )
                        loader._set_sampling_state(state)
                        sample = await loader._sample_batch()
                        assert sample.batch is not None
                        self.assertEqual(
                            set(sample.batch.boards.flatten().tolist()), {1, 2}
                        )
                        # Fixed-seed uniform draws must not prefer the 10x larger host.
                        small_host_samples = int(sample.batch.boards.eq(1).sum().item())
                        self.assertGreaterEqual(small_host_samples, 40)
                        self.assertLessEqual(small_host_samples, 88)
                finally:
                    await asyncio.gather(*(procs.stop() for procs in owned))

    async def test_resize_and_rdma_sampling(self) -> None:
        """Persist four actors, restore three then five, and sample through the real loader."""

        with (
            configured(
                rdma_disable_ibverbs=True,
                rdma_allow_tcp_fallback=True,
                stop_actor_timeout="5s",
                mesh_terminate_timeout="15s",
            ),
            tempfile.TemporaryDirectory() as root,
        ):
            async with asyncio.timeout(120):
                for count in (4, 3, 5):
                    procs = this_host().spawn_procs(
                        per_host={"replay_shard": count}, name=f"replay_test_{count}"
                    )
                    exporter = SampleInsertExporter()

                    try:
                        replay = procs.flatten("replay_shard").spawn(
                            f"replay_{count}",
                            ReplayActor,
                            ReplayConfig(capacity=1024, page_games=32),
                            "run",
                            count,
                            root,
                        )
                        await replay.initialized

                        if count == 4:
                            for rank in range(count):
                                packed = PackedTrainingBatch(
                                    1,
                                    1,
                                    1,
                                    b"\x01",
                                    b"\x01",
                                    struct.pack("=f", 1),
                                    struct.pack("=f", 1),
                                )
                                batch = SampleInsertBatch(
                                    tuple(
                                        SampleGame(
                                            packed,
                                            SampleGameId(
                                                "run#self_play", rank, 0, episode
                                            ),
                                        )
                                        for episode in range(40)
                                    )
                                )

                                async with exporter.export({rank: batch}) as sources:
                                    await replay.slice(replay_shard=rank).add.call_one(
                                        sources[rank]
                                    )

                        result = await replay.status.call()
                        observation = reduce(
                            ReplayStatus.add, result.values(), ReplayStatus()
                        ).observation()
                        self.assertEqual(
                            observation.resident_games, 160 if count == 4 else 128
                        )
                        loader = ReplayDataLoader(
                            replay, 0, ReplayConfig(), 16, 16, None, 17, (1, 1)
                        )
                        loader._set_sampling_state(
                            ReplaySamplingState(
                                0,
                                tuple(
                                    actor
                                    for actor, count in enumerate(
                                        observation.resident_examples_by_actor
                                    )
                                    if count > 0
                                ),
                            )
                        )
                        sample = await loader._sample_batch()
                        assert sample.batch is not None
                        self.assertEqual(len(sample.batch), 16)
                        self.assertEqual(sample.batch.boards.sum().item(), 16)
                        await replay.shutdown_loop.call()
                    finally:
                        try:
                            await exporter.close()
                        finally:
                            await procs.stop()

    async def test_rdma_insertion_reuse_and_discard(self) -> None:
        """Preserve packed bytes and keep replay alive when a producer region disappears."""

        def batch(marker: int, count: int) -> SampleInsertBatch:
            """Build one distinct packed game with known board, policy, and outcome bytes."""

            return SampleInsertBatch(
                (
                    SampleGame(
                        PackedTrainingBatch(
                            count,
                            2,
                            2,
                            bytes((marker, marker)) * count,
                            b"\x01" * count,
                            struct.pack("=ff", 0.25, 0.75) * count,
                            struct.pack("=f", 1) * count,
                        ),
                        SampleGameId("rdma_insert#self_play", 0, 0, marker),
                    ),
                )
            )

        with configured(
            rdma_disable_ibverbs=True,
            rdma_allow_tcp_fallback=True,
            stop_actor_timeout="5s",
            mesh_terminate_timeout="15s",
        ):
            async with asyncio.timeout(60):
                procs = this_host().spawn_procs(per_host={"replay_shard": 1})
                exporter = SampleInsertExporter()

                try:
                    replay = procs.spawn(
                        "rdma_insert",
                        ReplayActor,
                        ReplayConfig(persist_pages=False),
                        "rdma_insert",
                        1,
                    )
                    await replay.initialized
                    previous = None
                    owned_copy = None

                    for marker, count in ((1, 2), (2, 1), (3, 5)):
                        expected = batch(marker, count)

                        async with exporter.export({0: expected}) as sources:
                            source = sources[0]
                            read_copy = await source.read()
                            self.assertEqual(read_copy, expected)

                            if marker == 1:
                                owned_copy = read_copy
                            elif marker == 2:
                                self.assertIs(source.buffer, previous)
                            else:
                                self.assertIsNot(source.buffer, previous)

                            await replay.add.call_one(source)
                            previous = source.buffer

                    self.assertEqual(owned_copy, batch(1, 2))

                    with self.assertRaises(asyncio.CancelledError):
                        async with exporter.export({0: batch(4, 1)}) as sources:
                            abandoned = sources[0].buffer
                            raise asyncio.CancelledError

                    async with exporter.export({0: batch(5, 1)}) as sources:
                        self.assertIsNot(sources[0].buffer, abandoned)
                        await replay.add.call_one(sources[0])
                        await replay.add.call_one(sources[0])

                    async with exporter.export({0: batch(6, 1)}) as sources:
                        await sources[0].buffer.drop()

                        with self.assertRaisesRegex(Exception, "buffer .* not found"):
                            await replay.add.call_one(sources[0])

                        await exporter.discard()

                    status = await replay.status.call_one()
                    assert isinstance(status, ReplayStatus)
                    self.assertEqual((status.games, status.positions), (4, 9))
                finally:
                    try:
                        await exporter.close()
                    finally:
                        await procs.stop()
