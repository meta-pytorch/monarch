# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Strict msgspec records for the non-tensor parts of a checkpoint file."""

from __future__ import annotations

from typing import Annotated, Any

import msgspec
import torch

_NonNegativeInt = Annotated[int, msgspec.Meta(ge=0)]
_PositiveInt = Annotated[int, msgspec.Meta(gt=0)]


class LearnerRecoveryState(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """Saved optimizer/publish counters and the learner's replay pacing state.

    ``replay_pacing`` is opaque plain-builtins state owned by the learner
    actor's replay loader (``application/replay_pacing.py`` validates it), or
    None before the learner observes any replay run. The counters must equal
    the enclosing checkpoint's ``iteration`` and ``step``; loading a
    checkpoint rejects a mismatch.
    """

    iteration: _NonNegativeInt
    step: _NonNegativeInt
    replay_pacing: dict[str, Any] | None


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
    in-memory form of this record.
    """

    model_state: dict[str, torch.Tensor]
    optimizer_type: str | None
    optimizer_state: dict[str, Any] | None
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
