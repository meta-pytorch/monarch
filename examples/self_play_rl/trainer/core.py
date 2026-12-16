# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterable, Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path
from typing import Any, Generic, TypeVar

import torch
import torch.distributed as dist
from monarch.actor import traced
from torch.nn.parallel import DistributedDataParallel
from torch.profiler import record_function

from ..checkpoints import CheckpointPayload
from ..games.base import Game
from ..networks.runtime import device_for_rank, warmup_cuda_cublas
from ..samples import TrainingBatch
from .config import LearnerConfig
from .state import LearnerDurableState
from .step import ReplayBatchResult, train_replay_batch

StateT = TypeVar("StateT")

_DISTRIBUTED_TIMEOUT = timedelta(minutes=5)


@dataclass(frozen=True)
class TrainingStep:
    """Result after a successful optimizer step and any peer acknowledgement.

    ``gradient_norm`` is the global gradient L2 norm before any clipping.
    ``training_time_s`` measures the local training call, including its DDP
    collectives, but excludes batch loading and the peer acknowledgement.
    ``iteration_completed`` marks a completed ``batches_per_publish`` group.
    """

    step: int
    iteration: int
    losses: tuple[float, float, float]
    gradient_norm: float
    training_time_s: float
    iteration_completed: bool


class Trainer(Generic[StateT]):
    """Owns rank-local model, optimizer, and distributed training state."""

    def __init__(
        self,
        game: Game[StateT],
        config: LearnerConfig,
        seed: int,
        checkpoint: CheckpointPayload | None,
        rank: int,
        world_size: int,
        cuda_devices: Sequence[int] | None,
        distributed_init_file: str | None,
        device_type: str | None = None,
    ) -> None:
        """Create rank-local training state and optionally join a DDP process group.

        Global batch size must divide evenly across world_size. For multiple
        ranks, distributed_init_file must be an absolute shared rendezvous path.
        Uses NCCL on CUDA and Gloo on CPU. A loaded ``checkpoint`` restores
        model, optimizer, and durable counters; None starts fresh training.
        max_iterations counts additional iterations this run.
        Construction blocks during device warmup, restore, and peer rendezvous.
        """

        if world_size <= 0 or not 0 <= rank < world_size:
            raise ValueError(
                f"invalid learner rank topology rank={rank} world_size={world_size}"
            )

        if config.batch_size % world_size != 0:
            raise ValueError(
                "learner batch size must be divisible by the learner world size: "
                f"batch_size={config.batch_size} world_size={world_size}"
            )

        rank_batch_size = config.batch_size // world_size

        if (
            config.microbatch_size is not None
            and config.microbatch_size > rank_batch_size
        ):
            raise ValueError(
                "learner microbatch size must not exceed the rank-local batch size: "
                f"microbatch_size={config.microbatch_size} "
                f"rank_batch_size={rank_batch_size}"
            )

        self.game = game
        self.config = config
        self.rank = rank
        self.world_size = world_size
        self.device = device_for_rank(rank, cuda_devices, device_type)

        if self.device.type == "cuda":
            torch.cuda.set_device(self.device)
            warmup_cuda_cublas(self.device)

        rank_seed_offset = rank * 9973
        self.augmentation_rng = torch.Generator().manual_seed(
            seed + 29 + rank_seed_offset
        )
        self._batches_since_publish = 0
        self.durable_state = LearnerDurableState.load_or_fresh(
            game,
            config,
            self.device,
            seed=seed,
            checkpoint=checkpoint,
        )
        self._first_iteration = self.durable_state.iteration
        self._training_model: torch.nn.Module = self.durable_state.model

        try:
            self._initialize_distributed(distributed_init_file)
        except BaseException:
            self.close()
            raise

    @property
    def rank_batch_size(self) -> int:
        """Return this rank's share of the configured global batch size."""

        return self.config.batch_size // self.world_size

    def _initialize_distributed(self, init_file: str | None) -> None:
        """Join the configured process group and wrap the model, or skip for one rank.

        All ranks must enter with a consistent topology and shared rendezvous
        file. Missing/non-absolute paths raise ValueError; peer failures or the
        five-minute rendezvous timeout propagate from torch.distributed.
        """

        if self.world_size == 1:
            return

        if init_file is None:
            raise ValueError(
                "distributed_init_file must be configured when learner world size > 1"
            )

        distributed_init_file = Path(init_file)

        if not distributed_init_file.is_absolute():
            raise ValueError("distributed_init_file must be an absolute path")

        if self.device.type == "cuda":
            torch.cuda.set_device(self.device)

        dist.init_process_group(
            backend="nccl" if self.device.type == "cuda" else "gloo",
            init_method=f"file://{distributed_init_file}",
            world_size=self.world_size,
            rank=self.rank,
            timeout=_DISTRIBUTED_TIMEOUT,
        )
        self._training_model = DistributedDataParallel(
            self.durable_state.model,
            device_ids=[self.device.index] if self.device.type == "cuda" else None,
            output_device=self.device.index if self.device.type == "cuda" else None,
        )

    def train_batch(self, batch: TrainingBatch) -> ReplayBatchResult:
        """Perform one blocking optimizer step and advance publication counters.

        Augments rank-local samples, accumulates microbatch gradients, and clips
        them to ``max_gradient_norm`` when configured. All DDP ranks must call
        together. Rank zero returns losses averaged across ranks, while other
        ranks return local losses. The pre-clip gradient norm is identical on
        every rank because DDP synchronizes gradients. Updates the
        learning-rate schedule for the next step.
        """

        if self.device.type == "cuda":
            torch.cuda.set_device(self.device)

        with record_function(f"train step {self.durable_state.step}"):
            result = train_replay_batch(
                self.game,
                self._training_model,
                self.durable_state.optimizer,
                batch,
                self.augmentation_rng,
                self.device,
                self.config.microbatch_size,
                self.config.max_gradient_norm,
            )

        if self.world_size > 1:
            values = torch.tensor(
                (result.loss, result.policy_loss, result.value_loss),
                dtype=torch.float64,
                device=self.device,
            )
            dist.reduce(values, dst=0)

            if self.rank == 0:
                loss, policy_loss, value_loss = (
                    float(value) / self.world_size for value in values.tolist()
                )
                result = replace(
                    result, loss=loss, policy_loss=policy_loss, value_loss=value_loss
                )

        self.durable_state.complete_optimizer_step(self.config)
        self._batches_since_publish += 1

        if self._batches_since_publish >= self.config.batches_per_publish:
            self._batches_since_publish = 0
            self.durable_state.iteration += 1

        return result

    async def run(
        self,
        data_loader: AsyncIterable[TrainingBatch],
        *,
        before_step: Callable[[int], Awaitable[object] | None] | None = None,
        on_step: Callable[[TrainingStep], Awaitable[None]] | None = None,
    ) -> None:
        """Train from an async batch source without actor or replay dependencies.

        Stop when the source ends or this instance completes ``max_iterations``
        additional iterations. The caller owns the source and trainer lifetime.

        After loading a batch, call ``before_step`` with the next optimizer step.
        It can start peer work and return its completion awaitable. Train locally
        in a thread so async fetching and control messages can continue, then
        await the peer completion before calling ``on_step``. Report callbacks
        can save checkpoints or publish weights when an iteration completes.
        Source, training, peer, and callback errors propagate to the caller.
        """

        batches = aiter(data_loader)

        while (
            self.durable_state.iteration - self._first_iteration
            < self.config.max_iterations
        ):
            try:
                batch = await anext(batches)
            except StopAsyncIteration:
                return

            peer_step = (
                before_step(self.durable_state.step + 1)
                if before_step is not None
                else None
            )
            result = await self.train_step(batch, peer_step=peer_step)

            if on_step is not None:
                await on_step(result)

    @traced
    async def train_step(
        self,
        batch: TrainingBatch,
        *,
        peer_step: Awaitable[object] | None = None,
    ) -> TrainingStep:
        """Train without blocking async callers and await optional peer work.

        Schedule the peer awaitable before local training. If either fails,
        cancel and collect the peer task before propagating the error.
        """

        peer = asyncio.ensure_future(peer_step) if peer_step is not None else None

        try:
            started_at = time.monotonic()
            result = await asyncio.to_thread(self.train_batch, batch)
            training_time_s = time.monotonic() - started_at

            if peer is not None:
                await peer
        except BaseException:
            if peer is not None:
                peer.cancel()
                await asyncio.gather(peer, return_exceptions=True)

            raise

        return TrainingStep(
            step=self.durable_state.step,
            iteration=self.durable_state.iteration,
            losses=(result.loss, result.policy_loss, result.value_loss),
            gradient_norm=result.gradient_norm,
            training_time_s=training_time_s,
            iteration_completed=self._batches_since_publish == 0,
        )

    def snapshot_checkpoint(
        self, replay_pacing: dict[str, Any] | None = None
    ) -> CheckpointPayload:
        """Copy rank-local model, optimizer, and durable counters into a CPU checkpoint.

        ``replay_pacing`` is opaque caller state (plain builtins) stored under
        ``metadata.learner_state.replay_pacing``. Blocks while tensors are
        copied; call only between optimizer steps.
        """

        return self.durable_state.snapshot_checkpoint(replay_pacing)

    def close(self) -> None:
        """Destroy the process-wide distributed group if present and unwrap the model.

        Call only after training and peer work have stopped. This trainer owns
        the process group; close also affects other users of that global group.
        """

        if dist.is_initialized():
            dist.destroy_process_group()

        self._training_model = self.durable_state.model
