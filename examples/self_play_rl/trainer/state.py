# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, TypeVar

import torch
import torch.optim as optim

from ..checkpoints import CheckpointMetadata, CheckpointPayload, LearnerRecoveryState
from ..games.base import Game
from ..networks.runtime import warmup_cuda_model
from .config import LearnerConfig

StateT = TypeVar("StateT")

logger: logging.Logger = logging.getLogger(__name__)


@dataclass
class LearnerDurableState:
    """Model, SGD optimizer, architecture metadata, and resumable training counters.

    Model/optimizer tensors live on the rank's device; snapshot_checkpoint
    copies them and the counters for durable storage. Mutation and snapshots
    must be serialized by the owning trainer.
    """

    model: torch.nn.Module
    optimizer: optim.SGD
    hidden_size: int
    residual_blocks: int
    step: int
    iteration: int

    @staticmethod
    def _new_optimizer(
        model: torch.nn.Module,
        config: LearnerConfig,
        step: int,
    ) -> optim.SGD:
        """Create foreach SGD using the configured schedule at the supplied step."""

        return optim.SGD(
            model.parameters(),
            lr=config.learning_rate_at_step(step),
            momentum=config.momentum,
            weight_decay=config.weight_decay,
            foreach=True,
        )

    @classmethod
    def load_or_fresh(
        cls,
        game: Game[StateT],
        config: LearnerConfig,
        device: torch.device,
        *,
        seed: int,
        checkpoint: CheckpointPayload | None,
    ) -> LearnerDurableState:
        """Seed PyTorch, build fresh state or restore ``checkpoint``, and warm up CUDA.

        This performs synchronous device work and modifies PyTorch's global RNG
        state. Incompatible checkpoints and device initialization errors propagate.
        """

        torch.manual_seed(seed)

        if checkpoint is None:
            state = cls.fresh(game, config, device)
            source = "fresh"
        else:
            state = cls.restore(game, config, device, checkpoint)
            source = "checkpoint"

        warmup_cuda_model(game, state.model, device)
        logger.info(
            f"initialized learner state source={source} step={state.step} "
            f"iteration={state.iteration} effective_learning_rates="
            f"{tuple(group['lr'] for group in state.optimizer.param_groups)}"
        )

        return state

    @classmethod
    def fresh(
        cls,
        game: Game[StateT],
        config: LearnerConfig,
        device: torch.device,
    ) -> LearnerDurableState:
        """Build a game model and SGD on device with zero steps and iterations."""

        hidden_size = config.hidden_size
        residual_blocks = config.residual_blocks
        model = game.build_model(
            hidden_size=hidden_size,
            residual_blocks=residual_blocks,
        ).to(device)

        return cls(
            model=model,
            optimizer=cls._new_optimizer(model, config, 0),
            hidden_size=hidden_size,
            residual_blocks=residual_blocks,
            step=0,
            iteration=0,
        )

    @classmethod
    def restore(
        cls,
        game: Game[StateT],
        config: LearnerConfig,
        device: torch.device,
        payload: CheckpointPayload,
    ) -> LearnerDurableState:
        """Restore checkpoint architecture/weights/counters and optional SGD momentum.

        Current config overrides learning rate, momentum, and weight decay;
        saved architecture takes precedence over config shape. A weight-only
        checkpoint (no optimizer state) starts with fresh SGD momentum.
        """

        model = payload.build_model(game).to(device)
        optimizer = cls._new_optimizer(model, config, payload.step)
        cls._restore_optimizer_state(
            optimizer,
            payload,
            config,
            payload.step,
            device,
        )

        return cls(
            model=model,
            optimizer=optimizer,
            hidden_size=payload.hidden_size,
            residual_blocks=payload.residual_blocks,
            step=payload.step,
            iteration=payload.iteration,
        )

    @staticmethod
    def _restore_optimizer_state(
        optimizer: optim.SGD,
        payload: CheckpointPayload,
        config: LearnerConfig,
        step: int,
        device: torch.device,
    ) -> None:
        """Restore compatible SGD state, move tensors to device, and apply current config.

        Missing state leaves fresh SGD. An optimizer type mismatch raises
        ValueError rather than discarding saved momentum silently.
        """

        optimizer_state = payload.optimizer_state

        if optimizer_state is None:
            return

        checkpoint_optimizer_type = payload.optimizer_type
        expected_optimizer_type = type(optimizer).__name__

        if checkpoint_optimizer_type != expected_optimizer_type:
            raise ValueError(
                "checkpoint optimizer type must be "
                f"{expected_optimizer_type}; got {checkpoint_optimizer_type!r}"
            )

        optimizer.load_state_dict(optimizer_state)
        LearnerDurableState._set_optimizer_hyperparameters(optimizer, config, step)

        for parameter_state in optimizer.state.values():
            for key, value in parameter_state.items():
                if isinstance(value, torch.Tensor):
                    parameter_state[key] = value.to(device)

    @staticmethod
    def _set_optimizer_hyperparameters(
        optimizer: optim.Optimizer,
        config: LearnerConfig,
        step: int,
    ) -> None:
        """Set every parameter group's scheduled rate, momentum, and weight decay."""

        learning_rate = config.learning_rate_at_step(step)

        for param_group in optimizer.param_groups:
            param_group["lr"] = learning_rate
            param_group["momentum"] = config.momentum
            param_group["weight_decay"] = config.weight_decay

    def complete_optimizer_step(self, config: LearnerConfig) -> None:
        """Advance the durable step and install hyperparameters for the next update."""

        self.step += 1
        self._set_optimizer_hyperparameters(self.optimizer, config, self.step)

    def snapshot_checkpoint(
        self, replay_pacing: dict[str, Any] | None = None
    ) -> CheckpointPayload:
        """Copy training tensors to CPU with matching iteration and step counters.

        ``replay_pacing`` is the caller's plain-builtins pacing state, stored
        unchanged under ``metadata.learner_state.replay_pacing``. This blocks
        while device tensors are copied.
        """

        return CheckpointPayload.from_training_snapshot(
            model=self.model,
            optimizer=self.optimizer,
            step=self.step,
            hidden_size=self.hidden_size,
            residual_blocks=self.residual_blocks,
            metadata=CheckpointMetadata(
                self.iteration,
                LearnerRecoveryState(
                    iteration=self.iteration,
                    step=self.step,
                    replay_pacing=replay_pacing,
                ),
            ),
        )
