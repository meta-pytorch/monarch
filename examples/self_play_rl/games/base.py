# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import random
from abc import ABC, abstractmethod
from typing import Generic, Mapping, Sequence, TYPE_CHECKING, TypeVar

import torch
import torch.nn as nn

from ..mcts_py import MCTSConfig, Predictor, SelfPlayEngine

if TYPE_CHECKING:
    from ..samples import TrainingBatch

StateT = TypeVar("StateT")


class Game(ABC, Generic[StateT]):
    """What training, self-play, and benchmarks need from a two-player game.

    Generic code never inspects states or predictors: it builds models, hands
    predictors from ``create_predictor`` back to the same game's engines, and
    encodes replay samples. Rules (legal moves, stepping, scoring) live on the
    concrete game.
    """

    @abstractmethod
    def initial_state(self) -> StateT:
        """Return a fresh initial position with the first player's turn."""

        raise NotImplementedError

    @property
    @abstractmethod
    def replay_layout(self) -> tuple[int, int]:
        """Return ``(board_len, policy_len)``, the widths of one packed replay row.

        ``board_len`` int8 values encode a position's board; ``policy_len``
        float32 values hold its search policy, one per action.
        """

        raise NotImplementedError

    @abstractmethod
    def encode_states(self, states: Sequence[StateT]) -> torch.Tensor:
        """Encode states in input order as a CPU model-input batch with game-specific planes."""

        raise NotImplementedError

    @abstractmethod
    def encode_training_boards(
        self,
        boards: torch.Tensor,
        to_plays: torch.Tensor,
    ) -> torch.Tensor:
        """Encode packed training board/player tensors into model input on their device.

        Board layout and plane count belong to the game implementation. Inputs
        must follow the shared sample schema and this game's feature widths.
        """

        raise NotImplementedError

    @abstractmethod
    def build_model(
        self,
        hidden_size: int,
        residual_blocks: int,
    ) -> nn.Module:
        """Build a trainable CPU policy/value model of the game's architecture.

        ``hidden_size`` is the trunk width and ``residual_blocks`` the trunk
        depth. Outputs are policy logits of the game's action count and one
        value per input. The caller controls device placement and train/eval mode.
        """

        raise NotImplementedError

    @abstractmethod
    def create_predictor(
        self,
        model: nn.Module,
        *,
        max_batch_size: int,
        fp8_inference: bool | None = None,
    ) -> Predictor:
        """Wrap a trained model as the predictor this game's native search calls.

        Games usually return an ``inference.PackedModelPredictor`` subclass.

        The predictor runs on the model's device and leaves the model's weights
        unchanged. On CUDA it captures CUDA graphs for batches up to
        ``max_batch_size``. ``fp8_inference=True`` runs a CUDA
        ``ResidualPolicyValueNet`` through FP8 kernels on an SM90+ GPU, with
        scales calibrated on synthetic positions; other models or devices raise
        ValueError. False uses BF16. None uses FP8 only where this game finds
        it faster and ``networks.fp8_inference_available`` accepts the model.
        """

        raise NotImplementedError

    @abstractmethod
    def create_self_play_engine(
        self,
        predictor: Predictor,
        config: MCTSConfig,
        rng: random.Random,
        add_root_noise: bool,
        checkpoint_version: int,
    ) -> SelfPlayEngine:
        """Start a native self-play engine that yields completed games.

        The engine searches with ``predictor`` under ``checkpoint_version`` and
        with ``config``; ``rng`` seeds it. The caller owns engine lifetime,
        predictor lifetime, and replay delivery.
        """

        raise NotImplementedError

    def synthetic_training_batch(
        self,
        batch_size: int,
        generator: torch.Generator,
    ) -> TrainingBatch:
        """Return seeded random CPU training samples in this game's replay layout.

        Positions need not be legal; benchmarks use them to size learner steps.
        Games without a synthetic layout raise NotImplementedError.
        """

        raise NotImplementedError(
            f"{type(self).__name__} does not implement synthetic training batches"
        )

    def augment_training_batch(
        self,
        batch: TrainingBatch,
        generator: torch.Generator,
    ) -> TrainingBatch:
        """Return the input batch unchanged; symmetric games may override augmentation."""

        return batch

    @abstractmethod
    def restore_self_play_engine(
        self,
        snapshot: bytes,
        predictors: Mapping[int, Predictor],
        config: MCTSConfig,
    ) -> SelfPlayEngine | None:
        """Replay the games of ``SelfPlaySnapshot.data`` and resume them.

        Resumed games use root noise and start their next move with a new search
        tree. ``predictors`` maps checkpoint versions to predictors. Games pinned
        to a version without one, and games that do not replay under this game's
        rules, are dropped and logged. Restored games keep their pinned settings;
        games admitted later use ``config``. Return None, and log why, for bytes
        that do not decode, a worker count other than ``config.worker_threads``,
        or no predictor for the current checkpoint. The snapshot does not record
        the game's rules, so a snapshot from other rules can resume. The caller
        owns the restored engine and predictors.
        """

        raise NotImplementedError
