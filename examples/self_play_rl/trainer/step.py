# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import contextlib
import math
from dataclasses import dataclass
from typing import TypeVar

import torch
from torch.nn.parallel import DistributedDataParallel

from ..games.base import Game
from ..samples import TrainingBatch

StateT = TypeVar("StateT")


@dataclass(frozen=True)
class ReplayBatchResult:
    """Rank-local losses and gradient norm from one ``train_replay_batch`` update.

    The losses are sample-weighted means: ``loss`` is ``policy_loss`` (policy
    cross-entropy) plus ``value_loss`` (value squared error). ``gradient_norm``
    is the global L2 norm of the accumulated gradient before clipping.
    """

    loss: float
    policy_loss: float
    value_loss: float
    gradient_norm: float


def train_replay_batch(
    game: Game[StateT],
    model: torch.nn.Module,
    optimizer: torch.optim.Optimizer,
    samples: TrainingBatch,
    augmentation_rng: torch.Generator,
    device: torch.device,
    microbatch_size: int | None = None,
    max_gradient_norm: float | None = None,
) -> ReplayBatchResult:
    """Augment a rank-local batch and apply one SGD/optimizer update.

    When max_gradient_norm is set, gradients above it are scaled down
    to that norm (direction kept) before the step; None only measures.
    Microbatches accumulate gradients before a single optimizer step; DDP
    synchronizes only the final microbatch, so every rank sees the same norm.
    Moves encoded inputs and targets to device and validates normalized
    policies and outcomes in [-1, 1]. Empty batches/invalid targets raise
    ValueError; non-finite loss or gradient norm raises FloatingPointError.
    Errors can leave accumulated gradients, but do not run optimizer.step.
    Loss validation and reporting can synchronize the device.
    """

    samples = game.augment_training_batch(samples, augmentation_rng)
    sample_count = len(samples)

    if sample_count == 0:
        raise ValueError("replay batch must not be empty")

    if microbatch_size is None:
        microbatch_size = sample_count

    if microbatch_size <= 0:
        raise ValueError("learner microbatch size must be positive")

    model.train()
    optimizer.zero_grad()
    total_loss = 0.0
    total_policy_loss = 0.0
    total_value_loss = 0.0

    for start in range(0, sample_count, microbatch_size):
        stop = min(start + microbatch_size, sample_count)
        microbatch = TrainingBatch(
            boards=samples.boards[start:stop],
            to_plays=samples.to_plays[start:stop],
            policies=samples.policies[start:stop],
            outcomes=samples.outcomes[start:stop],
        )
        weight = len(microbatch) / sample_count
        synchronize = stop == sample_count
        sync_context = (
            contextlib.nullcontext()
            if synchronize or not isinstance(model, DistributedDataParallel)
            else model.no_sync()
        )

        with sync_context:
            boards = game.encode_training_boards(
                microbatch.boards.to(device),
                microbatch.to_plays.to(device),
            )
            policies = microbatch.policies.to(device)
            outcomes = microbatch.outcomes.to(device)
            valid_targets = (
                (policies >= 0.0).all()
                & torch.isclose(
                    policies.sum(dim=1),
                    torch.ones(len(policies), device=device),
                    rtol=1e-4,
                    atol=1e-4,
                ).all()
                & (outcomes >= -1.0).all()
                & (outcomes <= 1.0).all()
            )

            if not bool(valid_targets.item()):
                raise ValueError(
                    "replay batch contains invalid policy or outcome targets"
                )

            logits, values = model(boards)
            values = values.reshape(-1)
            outcomes = outcomes.reshape(-1)
            policy_loss = (
                -(policies * torch.log_softmax(logits, dim=1)).sum(dim=1).mean()
            )
            value_loss = ((values - outcomes) ** 2).mean()
            loss = policy_loss + value_loss

            loss_value = loss.item()

            if not math.isfinite(loss_value):
                raise FloatingPointError("learner loss is not finite")

            (loss * weight).backward()

        total_loss += loss_value * weight
        total_policy_loss += float(policy_loss.item()) * weight
        total_value_loss += float(value_loss.item()) * weight

    gradient_norm = float(
        torch.nn.utils.clip_grad_norm_(
            model.parameters(),
            math.inf if max_gradient_norm is None else max_gradient_norm,
        ).item()
    )

    if not math.isfinite(gradient_norm):
        raise FloatingPointError("learner gradient norm is not finite")

    optimizer.step()

    return ReplayBatchResult(
        loss=total_loss,
        policy_loss=total_policy_loss,
        value_loss=total_value_loss,
        gradient_norm=gradient_norm,
    )
