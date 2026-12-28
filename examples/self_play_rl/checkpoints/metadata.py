# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Strict msgspec records for the non-tensor parts of a checkpoint file."""

from __future__ import annotations

import math
from typing import Annotated

import msgspec
import torch

_NonNegativeInt = Annotated[int, msgspec.Meta(ge=0)]
_PositiveInt = Annotated[int, msgspec.Meta(gt=0)]
_NonEmptyStr = Annotated[str, msgspec.Meta(min_length=1)]


class ReplayPacingState(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """The learner's replay pacing tracker as saved in a checkpoint.

    ``application/replay_pacing.py`` owns the tracker. ``replay_examples_high_water``
    and ``replay_epoch_ids`` have one entry per replay actor. A None
    ``target_replay_ratio`` records disabled pacing.
    """

    target_replay_ratio: float | None
    train_sample_credit: float
    replay_run_id: _NonEmptyStr
    warmup_complete: bool
    replay_examples_high_water: tuple[_NonNegativeInt, ...]
    replay_epoch_ids: tuple[_NonEmptyStr, ...]

    def __post_init__(self) -> None:
        """Reject non-finite credit/ratios and inconsistent actor counter vectors."""

        if self.target_replay_ratio is not None and (
            not math.isfinite(self.target_replay_ratio) or self.target_replay_ratio <= 0
        ):
            raise ValueError("target replay ratio must be positive and finite")

        if not math.isfinite(self.train_sample_credit) or self.train_sample_credit < 0:
            raise ValueError("train sample credit must be non-negative and finite")

        if not self.replay_examples_high_water:
            raise ValueError("actor state high-water list must not be empty")

        if len(self.replay_epoch_ids) != len(self.replay_examples_high_water):
            raise ValueError("actor state replay identity must match high-water list")


class LearnerRecoveryState(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """Saved optimizer/publish counters and the learner's replay pacing state.

    ``replay_pacing`` is None before the learner observes any replay run.
    The counters must equal
    the enclosing checkpoint's ``iteration`` and ``step``; loading a
    checkpoint rejects a mismatch.
    """

    iteration: _NonNegativeInt
    step: _NonNegativeInt
    replay_pacing: ReplayPacingState | None


class CheckpointMetadata(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
    omit_defaults=True,
):
    """Publish iteration and optional learner recovery snapshot.

    Weight-only snapshots (self-play recovery) set only ``iteration``. Learner
    snapshots also set ``learner_state``. No tensors are stored here.
    """

    iteration: _NonNegativeInt
    learner_state: LearnerRecoveryState | None = None


class ModelConfig(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """Architecture fields stored under ``model_config``, apart from ``hidden_size``."""

    residual_blocks: _PositiveInt


class CheckpointRecord(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """On-disk checkpoint schema: ``torch.save`` writes these fields as one dictionary.

    Tensors pass through decoding unchanged; every other field is checked
    strictly, unknown keys are rejected, and learner recovery counters must
    match ``step`` and ``metadata.iteration``. ``CheckpointPayload`` is the
    in-memory form of this record. ``sgd_momentum`` holds one SGD momentum
    buffer per optimizer parameter, in parameter-group order (None for a
    parameter without one), or is None for a weight-only checkpoint.
    """

    model_state: dict[str, torch.Tensor]
    sgd_momentum: tuple[torch.Tensor | None, ...] | None
    step: _NonNegativeInt
    hidden_size: _PositiveInt
    model_config: ModelConfig
    metadata: CheckpointMetadata

    def __post_init__(self) -> None:
        """Reject learner recovery counters that disagree with this checkpoint."""

        recovery = self.metadata.learner_state

        if recovery is None:
            return

        if (recovery.iteration, recovery.step) != (self.metadata.iteration, self.step):
            raise ValueError(
                "learner recovery counters do not match checkpoint: "
                f"state=(iteration={recovery.iteration}, step={recovery.step}) "
                f"checkpoint=(iteration={self.metadata.iteration}, step={self.step})"
            )
