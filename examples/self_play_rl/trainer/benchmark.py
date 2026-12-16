# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Learner memory and step-time preflight on synthetic training batches."""

from __future__ import annotations

import gc
import time
from dataclasses import dataclass
from typing import Any

import torch

from ..games.base import Game
from ..validation import NonNegativeInt, PositiveInt, ValidatedDataclass
from .step import train_replay_batch


_HIDDEN_SIZE = 256
_RESIDUAL_BLOCKS = 20
_LEARNING_RATE = 0.05
_MOMENTUM = 0.9
_WEIGHT_DECAY = 1e-4
_GIB = 1024**3


def parse_batch_sizes(value: str) -> tuple[int, ...]:
    """Parse comma-separated integers, skipping empty fields; do not validate ordering."""

    try:
        return tuple(int(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as error:
        raise ValueError("batch sizes must be comma-separated integers") from error


@dataclass(frozen=True)
class LearnerPreflightConfig(ValidatedDataclass):
    """Increasing learner batch sweep from 512, with warmup and measured step counts.

    min_headroom_bytes gates larger candidates using estimated reserved memory.
    This benchmark uses one GPU, the game's synthetic training batches, and a
    fixed 20-block, 256-channel network.
    """

    game: Game[Any]
    batch_sizes: tuple[PositiveInt, ...] = (512, 640, 768, 896, 1024)
    warmup_steps: PositiveInt = 1
    measured_steps: PositiveInt = 3
    min_headroom_bytes: NonNegativeInt = 2 * _GIB
    seed: int = 0

    def __post_init__(self) -> None:
        """Require increasing positive batches from 512 and valid step/headroom counts."""

        super().__post_init__()

        if not self.batch_sizes or self.batch_sizes[0] != 512:
            raise ValueError("learner preflight must start with batch 512")

        if tuple(sorted(set(self.batch_sizes))) != self.batch_sizes:
            raise ValueError("batch sizes must be strictly increasing")


@dataclass(frozen=True)
class LearnerBatchPreflightResult:
    """One synthetic training trial: synchronized step milliseconds and CUDA bytes.

    Loss fields describe the last measured step, not an average. Reserved memory
    includes allocator overhead; persistent memory is measured after warmup.
    """

    batch_size: int
    average_step_ms: float
    minimum_step_ms: float
    maximum_step_ms: float
    persistent_allocated_bytes: int
    peak_allocated_bytes: int
    peak_reserved_bytes: int
    device_total_bytes: int
    loss: float
    policy_loss: float
    value_loss: float

    @property
    def headroom_bytes(self) -> int:
        """Return device capacity minus peak reserved bytes, without clamping."""

        return self.device_total_bytes - self.peak_reserved_bytes

    def estimated_reserved_bytes(self, batch_size: int) -> int:
        """Extrapolate dynamic allocations linearly, retaining fixed and reserved overhead.

        This is a safety heuristic, not a guarantee that the next batch will fit.
        """

        dynamic_allocated = max(
            0,
            self.peak_allocated_bytes - self.persistent_allocated_bytes,
        )
        estimated_allocated = self.persistent_allocated_bytes + round(
            dynamic_allocated * batch_size / self.batch_size
        )
        reservation_overhead = max(
            0,
            self.peak_reserved_bytes - self.peak_allocated_bytes,
        )

        return estimated_allocated + reservation_overhead

    def format(self) -> str:
        """Format one readable result with millisecond timing and GiB memory units."""

        return (
            f"batch={self.batch_size} step_ms={self.average_step_ms:.1f} "
            f"step_range_ms={self.minimum_step_ms:.1f}-{self.maximum_step_ms:.1f} "
            f"peak_allocated_gib={self.peak_allocated_bytes / _GIB:.2f} "
            f"peak_reserved_gib={self.peak_reserved_bytes / _GIB:.2f} "
            f"headroom_gib={self.headroom_bytes / _GIB:.2f} "
            f"loss={self.loss:.6f} policy_loss={self.policy_loss:.6f} "
            f"value_loss={self.value_loss:.6f}"
        )


@dataclass(frozen=True)
class LearnerPreflightReport:
    """Ordered batch results with optional memory-gated or out-of-memory stopping reason."""

    device_name: str
    parameter_count: int
    results: tuple[LearnerBatchPreflightResult, ...]
    stopped_before_batch: int | None = None
    stop_reason: str | None = None

    def report(self) -> None:
        """Print device, all successful trials, and any early stop reason to stdout."""

        print(
            f"learner preflight device={self.device_name} "
            f"model=20x256 parameters={self.parameter_count}",
            flush=True,
        )

        for result in self.results:
            print(result.format(), flush=True)

        if self.stopped_before_batch is not None:
            print(
                f"stopped_before_batch={self.stopped_before_batch} "
                f"reason={self.stop_reason}",
                flush=True,
            )


def measure_learner_batches(
    config: LearnerPreflightConfig,
) -> LearnerPreflightReport:
    """Build a fixed network and sweep batches until memory headroom is insufficient.

    Require CUDA. Keep model and SGD state across cases; stop gracefully on
    CUDA out-of-memory, returning completed trials. Other failures propagate.
    This measures local steps without replay RPC or DDP synchronization.
    """

    if not torch.cuda.is_available():
        raise RuntimeError("learner preflight requires CUDA")

    device = torch.device("cuda", torch.cuda.current_device())
    torch.cuda.set_device(device)
    torch.manual_seed(config.seed)
    game = config.game
    model = game.build_model(
        hidden_size=_HIDDEN_SIZE,
        residual_blocks=_RESIDUAL_BLOCKS,
    ).to(device)
    optimizer = torch.optim.SGD(
        model.parameters(),
        lr=_LEARNING_RATE,
        momentum=_MOMENTUM,
        weight_decay=_WEIGHT_DECAY,
        foreach=True,
    )
    parameter_count = sum(parameter.numel() for parameter in model.parameters())
    device_properties = torch.cuda.get_device_properties(device)
    results: list[LearnerBatchPreflightResult] = []
    stopped_before_batch: int | None = None
    stop_reason: str | None = None

    for batch_size in config.batch_sizes:
        if results:
            estimated_reserved = results[-1].estimated_reserved_bytes(batch_size)
            estimated_headroom = device_properties.total_memory - estimated_reserved

            if estimated_headroom < config.min_headroom_bytes:
                stopped_before_batch = batch_size
                stop_reason = (
                    f"estimated headroom {estimated_headroom / _GIB:.2f} GiB is "
                    f"below required {config.min_headroom_bytes / _GIB:.2f} GiB"
                )
                break

        try:
            results.append(
                _run_batch(
                    game,
                    model,
                    optimizer,
                    device,
                    device_properties.total_memory,
                    batch_size,
                    config,
                )
            )
        except torch.OutOfMemoryError:
            optimizer.zero_grad(set_to_none=True)
            gc.collect()
            torch.cuda.empty_cache()
            stopped_before_batch = batch_size
            stop_reason = "CUDA out of memory"
            break

    return LearnerPreflightReport(
        device_name=device_properties.name,
        parameter_count=parameter_count,
        results=tuple(results),
        stopped_before_batch=stopped_before_batch,
        stop_reason=stop_reason,
    )


def _run_batch(
    game: Game[Any],
    model: torch.nn.Module,
    optimizer: torch.optim.Optimizer,
    device: torch.device,
    device_total_bytes: int,
    batch_size: int,
    config: LearnerPreflightConfig,
) -> LearnerBatchPreflightResult:
    """Warm up and time synchronized steps, mutating model and optimizer.

    Reset CUDA peak counters after warmup and cache cleanup. Return final
    loss components and memory peaks; CUDA and training errors propagate.
    """

    samples = game.synthetic_training_batch(
        batch_size, torch.Generator().manual_seed(config.seed + batch_size)
    )
    augmentation_rng = torch.Generator().manual_seed(config.seed + 29)

    for _ in range(config.warmup_steps):
        train_replay_batch(
            game,
            model,
            optimizer,
            samples,
            augmentation_rng,
            device,
        )

    torch.cuda.synchronize(device)
    gc.collect()
    torch.cuda.empty_cache()
    persistent_allocated = torch.cuda.memory_allocated(device)
    torch.cuda.reset_peak_memory_stats(device)

    step_times_ms = []
    results = []

    for _ in range(config.measured_steps):
        started_at = time.perf_counter()
        results.append(
            train_replay_batch(
                game,
                model,
                optimizer,
                samples,
                augmentation_rng,
                device,
            )
        )
        torch.cuda.synchronize(device)
        step_times_ms.append((time.perf_counter() - started_at) * 1000)

    result = results[-1]

    return LearnerBatchPreflightResult(
        batch_size=batch_size,
        average_step_ms=sum(step_times_ms) / len(step_times_ms),
        minimum_step_ms=min(step_times_ms),
        maximum_step_ms=max(step_times_ms),
        persistent_allocated_bytes=persistent_allocated,
        peak_allocated_bytes=torch.cuda.max_memory_allocated(device),
        peak_reserved_bytes=torch.cuda.max_memory_reserved(device),
        device_total_bytes=device_total_bytes,
        loss=result.loss,
        policy_loss=result.policy_loss,
        value_loss=result.value_loss,
    )
