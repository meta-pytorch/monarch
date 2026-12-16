# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Training-run recovery policy built on the checkpoint library."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from pathlib import Path

from ..checkpoints import CheckpointLayout, read_checkpoint_progress
from .config import TrainingConfig


@dataclass(frozen=True)
class TrainingRecoveryPoint:
    """Selected checkpoint, (iteration, optimizer step), and remaining publish iterations."""

    checkpoint: Path | None
    progress: tuple[int, int]
    remaining_iterations: int


@dataclass(frozen=True)
class TrainingRecoveryPlan:
    """Fixed run target and checkpoint selection policy across restarted attempts."""

    checkpoint_layout: CheckpointLayout
    base_resume_path: Path | None
    base_resume_progress: tuple[int, int]
    target_iteration: int

    @classmethod
    def from_config(cls, config: TrainingConfig) -> "TrainingRecoveryPlan":
        """Load optional base checkpoint and set target to base iteration plus requested work.

        Synchronously reads the trusted checkpoint's counters, not its tensors.
        The resulting target stays fixed across subsequent recovery attempts.
        """

        checkpoint_layout = CheckpointLayout(config.checkpoint_path().resolve())
        base_resume_path = (
            Path(config.resume_checkpoint).expanduser().resolve()
            if config.resume_checkpoint is not None
            else None
        )
        base_resume_progress = (0, 0)

        if base_resume_path is not None:
            base_resume_progress = read_checkpoint_progress(base_resume_path)

        return cls(
            checkpoint_layout=checkpoint_layout,
            base_resume_path=base_resume_path,
            base_resume_progress=base_resume_progress,
            target_iteration=base_resume_progress[0] + config.learner.max_iterations,
        )

    def select(self) -> TrainingRecoveryPoint:
        """Select latest.pt unless absent or older than the configured base checkpoint.

        Compare (iteration, step) lexicographically and clamp remaining work at
        zero. Corrupt checkpoints propagate errors rather than being ignored.
        """

        latest_path = self.checkpoint_layout.latest_path()
        checkpoint, progress = self.base_resume_path, self.base_resume_progress

        if latest_path.is_file():
            latest_progress = read_checkpoint_progress(latest_path)

            if latest_progress >= self.base_resume_progress:
                checkpoint, progress = latest_path, latest_progress

        return TrainingRecoveryPoint(
            checkpoint=checkpoint,
            progress=progress,
            remaining_iterations=max(0, self.target_iteration - progress[0]),
        )

    @staticmethod
    def resume_config(
        config: TrainingConfig,
        recovery: TrainingRecoveryPoint,
    ) -> TrainingConfig:
        """Copy config with the selected resume path and remaining iteration count.

        Preserve all other settings. A completed target raises ValueError because
        no new learner attempt is needed.
        """

        if recovery.remaining_iterations <= 0:
            raise ValueError("learner recovery must have remaining iterations")

        return replace(
            config,
            resume_checkpoint=(
                str(recovery.checkpoint) if recovery.checkpoint is not None else None
            ),
            learner=replace(
                config.learner,
                max_iterations=recovery.remaining_iterations,
            ),
        )

    async def validate_final_checkpoint(self) -> None:
        """Read latest.pt counters in a thread and require a checkpoint at or beyond target.

        Missing/corrupt files propagate errors; insufficient iteration progress
        raises RuntimeError even if live training reported completion.
        """

        latest_path = self.checkpoint_layout.latest_path()
        iteration, _ = await asyncio.to_thread(read_checkpoint_progress, latest_path)

        if iteration < self.target_iteration:
            raise RuntimeError(
                "training completed without a durable target checkpoint: "
                f"target_iteration={self.target_iteration} "
                f"final_iteration={iteration}"
            )


class RetryBudgetExhausted(RuntimeError):
    """A retry was refused because durable checkpoint progress did not advance."""


@dataclass
class RetryBudget:
    """Allow one retry per durable checkpoint progress point.

    ``progress`` is (iteration, optimizer step) of the selected recovery
    checkpoint. The first failure at new progress is retried; a second failure
    at the same progress is refused. Progress that falls below the last failure is refused. This class
    reads no files; callers supply progress from ``TrainingRecoveryPlan``.
    """

    label: str
    _progress: tuple[int, int] | None = None
    _failures: int = 0

    def record_failure(self, progress: tuple[int, int]) -> bool:
        """Count one failure at progress; return False if progress regressed.

        A regressed failure still counts, so the next ``check`` refuses the
        retry unless progress has recovered beyond the last failure.
        """

        if self._progress is not None and progress < self._progress:
            self._failures += 1

            return False

        if progress == self._progress:
            self._failures += 1
        else:
            self._progress, self._failures = progress, 1

        return True

    def check(self, progress: tuple[int, int], cause: BaseException) -> bool:
        """Decide a retry from the latest progress; return True if progress advanced.

        Raise ``RetryBudgetExhausted`` chained to cause if progress is below the
        last failure, or if more than one failure was counted at unchanged
        progress. Progress beyond the last failure resets the count. Before
        any failure this returns False.
        """

        if self._progress is None:
            return False

        if progress < self._progress:
            raise RetryBudgetExhausted(
                f"durable checkpoint progress regressed across {self.label} retry "
                f"from {self._progress} to {progress}"
            ) from cause

        if progress > self._progress:
            self._progress, self._failures = progress, 0

            return True

        if self._failures > 1:
            raise RetryBudgetExhausted(
                f"{self.label} failed again without durable checkpoint progress "
                f"at {progress}"
            ) from cause

        return False
