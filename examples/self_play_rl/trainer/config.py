# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Configuration for the actor-independent trainer."""

from __future__ import annotations

from dataclasses import dataclass, field

from ..validation import (
    NonNegativeFloat,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    UnitFloat,
    ValidatedDataclass,
)


@dataclass(frozen=True)
class FloatSchedulePoint(ValidatedDataclass):
    """A positive scalar that takes effect at an inclusive optimizer-step boundary."""

    start_step: NonNegativeInt
    value: PositiveFloat


@dataclass(frozen=True)
class FloatSchedule:
    """Piecewise-constant scalar schedule indexed by optimizer steps, not publishes.

    Before the first boundary, value_at uses the caller's default. Construction
    rejects unsorted or duplicate boundaries.
    """

    points: tuple[FloatSchedulePoint, ...] = ()

    @classmethod
    def from_cli(cls, raw_schedule: str) -> "FloatSchedule":
        """Parse comma-separated step:value pairs, sort, and validate unique boundaries.

        Whitespace-only input yields an empty schedule. Malformed or invalid
        entries raise ValueError.
        """

        raw_schedule = raw_schedule.strip()

        if not raw_schedule:
            return cls()

        points = []

        for raw_point in raw_schedule.split(","):
            start_text, value_text = raw_point.split(":", maxsplit=1)
            points.append(
                FloatSchedulePoint(
                    start_step=int(start_text),
                    value=float(value_text),
                )
            )

        return cls(tuple(sorted(points, key=lambda point: point.start_step)))

    def value_at(self, step: int, default: float) -> float:
        """Return the latest value whose boundary is at or before step, else default."""

        return next(
            (
                point.value
                for point in reversed(self.points)
                if point.start_step <= step
            ),
            default,
        )

    def __post_init__(self) -> None:
        """Require strictly increasing, unique optimizer steps."""

        previous_start: int | None = None

        for point in self.points:
            if previous_start is not None and point.start_step <= previous_start:
                raise ValueError(
                    "learning-rate schedule points must be sorted by unique start_step"
                )

            previous_start = point.start_step


@dataclass(frozen=True)
class LearnerConfig(ValidatedDataclass):
    """Network shape, SGD settings, global batch size, and publication cadence.

    Batch size spans all learner ranks; microbatch size controls local gradient
    accumulation. Each iteration publishes after batches_per_publish optimizer
    steps. Optional target_replay_ratio is the number of samples the learner
    may train on per sample inserted into replay; None disables this credit.
    The learner actor's replay loader applies it, not Trainer. Optional
    max_gradient_norm clips the global gradient L2 norm before each step; None
    disables clipping, but the learner still measures and reports the norm.
    """

    hidden_size: PositiveInt = 64
    residual_blocks: PositiveInt = 4
    learning_rate: PositiveFloat = 0.2
    momentum: UnitFloat = 0.9
    weight_decay: NonNegativeFloat = 1e-4
    learning_rate_schedule: FloatSchedule = field(default_factory=FloatSchedule)
    batch_size: PositiveInt = 256
    microbatch_size: PositiveInt | None = None
    batches_per_publish: PositiveInt = 32
    target_replay_ratio: PositiveFloat | None = None
    max_gradient_norm: PositiveFloat | None = None
    max_iterations: PositiveInt = 100

    def learning_rate_at_step(self, step: int) -> float:
        """Return the scheduled learning rate, falling back to the base rate."""

        return self.learning_rate_schedule.value_at(step, self.learning_rate)
