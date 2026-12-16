# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import tempfile
from dataclasses import replace
from pathlib import Path

import torch
from later.unittest import TestCase
from self_play_rl.checkpoints import CheckpointPayload
from self_play_rl.go.game import GO_HISTORY_LENGTH, GoGame
from self_play_rl.samples import TrainingBatch
from self_play_rl.trainer import LearnerConfig, Trainer


class _SyntheticDataLoader:
    def __init__(self, batch: TrainingBatch, count: int) -> None:
        self.batch = batch
        self.count = count
        self.consumed = 0

    def __aiter__(self) -> _SyntheticDataLoader:
        return self

    async def __anext__(self) -> TrainingBatch:
        if self.consumed == self.count:
            raise StopAsyncIteration

        self.consumed += 1

        return self.batch


class TrainerLoopTest(TestCase):
    async def asyncSetUp(self) -> None:
        self.original_threads = torch.get_num_threads()
        torch.set_num_threads(1)
        self.game = GoGame(5)
        self.config = LearnerConfig(
            hidden_size=16,
            residual_blocks=1,
            batch_size=8,
            batches_per_publish=2,
            max_iterations=2,
        )
        self.batch = TrainingBatch(
            boards=torch.zeros((8, GO_HISTORY_LENGTH * 25), dtype=torch.int8),
            to_plays=torch.ones(8, dtype=torch.int8),
            policies=torch.full((8, 26), 1.0 / 26),
            outcomes=torch.ones(8),
        )
        self.trainers: list[Trainer] = []

    async def asyncTearDown(self) -> None:
        for trainer in self.trainers:
            trainer.close()

        torch.set_num_threads(self.original_threads)

    def _trainer(
        self,
        config: LearnerConfig | None = None,
        checkpoint: Path | None = None,
    ) -> Trainer:
        trainer = Trainer(
            self.game,
            config or self.config,
            seed=7,
            checkpoint=(
                CheckpointPayload.load(checkpoint) if checkpoint is not None else None
            ),
            rank=0,
            world_size=1,
            cuda_devices=None,
            distributed_init_file=None,
            device_type="cpu",
        )
        self.trainers.append(trainer)

        return trainer

    async def test_checkpoint_continuation_matches_uninterrupted_training(self) -> None:
        uninterrupted = self._trainer(replace(self.config, max_iterations=4))
        await uninterrupted.run(_SyntheticDataLoader(self.batch, 8))
        first = self._trainer()
        await first.run(_SyntheticDataLoader(self.batch, 4))

        with tempfile.TemporaryDirectory() as directory:
            checkpoint = Path(directory) / "checkpoint.pt"
            checkpoint.write_bytes(first.snapshot_checkpoint().to_bytes())
            continued = self._trainer(checkpoint=checkpoint)
            self.assertEqual(continued.durable_state.step, 4)
            await continued.run(_SyntheticDataLoader(self.batch, 4))

        self.assertEqual(continued.durable_state.step, 8)
        self.assertEqual(continued.durable_state.iteration, 4)

        for expected, actual in zip(
            uninterrupted.durable_state.model.state_dict().values(),
            continued.durable_state.model.state_dict().values(),
            strict=True,
        ):
            torch.testing.assert_close(actual, expected)
