# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import copy
import unittest
from dataclasses import astuple

import torch
import torch.nn as nn
from self_play_rl.go.game import GoGame
from self_play_rl.samples import TrainingBatch
from self_play_rl.trainer import train_replay_batch


class _IdentityGame(GoGame):
    def augment_training_batch(
        self,
        batch: TrainingBatch,
        generator: torch.Generator,
    ) -> TrainingBatch:
        return batch

    def encode_training_boards(
        self,
        boards: torch.Tensor,
        to_plays: torch.Tensor,
    ) -> torch.Tensor:
        return boards.float()


class _TinyModel(nn.Module):
    def __init__(self) -> None:
        super().__init__()
        self.policy = nn.Linear(2, 3)
        self.value = nn.Linear(2, 1)

    def forward(self, boards: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        return self.policy(boards), torch.tanh(self.value(boards))


class TrainReplayBatchTest(unittest.TestCase):
    def test_microbatch_accumulation_matches_full_batch_step(self) -> None:
        torch.manual_seed(7)
        full_model = _TinyModel()
        micro_model = copy.deepcopy(full_model)
        full_optimizer = torch.optim.SGD(
            full_model.parameters(),
            lr=0.1,
            momentum=0.9,
            weight_decay=1e-4,
            foreach=True,
        )
        micro_optimizer = torch.optim.SGD(
            micro_model.parameters(),
            lr=0.1,
            momentum=0.9,
            weight_decay=1e-4,
            foreach=True,
        )
        policies = torch.rand((8, 3), dtype=torch.float32)
        samples = TrainingBatch(
            boards=torch.randint(-1, 2, (8, 2), dtype=torch.int8),
            to_plays=torch.ones(8, dtype=torch.int8),
            policies=policies / policies.sum(dim=1, keepdim=True),
            outcomes=torch.linspace(-1.0, 1.0, 8),
        )
        game = _IdentityGame(5)

        full_result = train_replay_batch(
            game,
            full_model,
            full_optimizer,
            samples,
            torch.Generator().manual_seed(11),
            torch.device("cpu"),
        )
        micro_result = train_replay_batch(
            game,
            micro_model,
            micro_optimizer,
            samples,
            torch.Generator().manual_seed(11),
            torch.device("cpu"),
            microbatch_size=2,
        )

        torch.testing.assert_close(
            torch.tensor(astuple(micro_result)),
            torch.tensor(astuple(full_result)),
        )

        for micro_parameter, full_parameter in zip(
            micro_model.parameters(),
            full_model.parameters(),
        ):
            torch.testing.assert_close(micro_parameter, full_parameter)

    def test_gradient_clipping_bounds_the_update_and_reports_preclip_norm(
        self,
    ) -> None:
        torch.manual_seed(7)
        policies = torch.rand((8, 3), dtype=torch.float32)
        samples = TrainingBatch(
            boards=torch.randint(-1, 2, (8, 2), dtype=torch.int8),
            to_plays=torch.ones(8, dtype=torch.int8),
            policies=policies / policies.sum(dim=1, keepdim=True),
            outcomes=torch.linspace(-1.0, 1.0, 8),
        )
        game = _IdentityGame(5)
        results = {}

        for limit in (None, 1e-3):
            torch.manual_seed(3)
            model = _TinyModel()
            before = [parameter.detach().clone() for parameter in model.parameters()]
            optimizer = torch.optim.SGD(model.parameters(), lr=1.0, foreach=True)
            gradient_norm = train_replay_batch(
                game,
                model,
                optimizer,
                samples,
                torch.Generator().manual_seed(11),
                torch.device("cpu"),
                max_gradient_norm=limit,
            ).gradient_norm
            update_norm = torch.linalg.vector_norm(
                torch.stack(
                    [
                        torch.linalg.vector_norm(parameter.detach() - start)
                        for parameter, start in zip(model.parameters(), before)
                    ]
                )
            )
            results[limit] = (gradient_norm, float(update_norm))

        unclipped_norm, unclipped_update = results[None]
        clipped_norm, clipped_update = results[1e-3]

        self.assertGreater(unclipped_norm, 1e-3)
        self.assertAlmostEqual(clipped_norm, unclipped_norm, places=5)
        self.assertAlmostEqual(unclipped_update, unclipped_norm, places=4)
        self.assertAlmostEqual(clipped_update, 1e-3, places=6)
