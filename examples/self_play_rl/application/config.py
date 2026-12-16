# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Composition configuration for Self-Play RL training applications."""

from __future__ import annotations

import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Generic, TypeVar

from ..games.base import Game
from ..mcts_py import MCTSConfig
from ..replay import PAGE_GAMES
from ..trainer import LearnerConfig
from ..validation import (
    NonEmptyStr,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    ValidatedDataclass,
)


DEFAULT_MESH_ADMIN_ADDR = "[::]:43021"
_JobT = TypeVar("_JobT")


def default_checkpoint_dir(run_name: str) -> str:
    """Choose ``~/self_play_rl_<run_name>_runs/run_<unix time>`` without creating it."""

    return str(
        Path.home() / f"self_play_rl_{run_name}_runs" / f"run_{int(time.time())}"
    )


@dataclass(frozen=True)
class IntSchedulePoint(ValidatedDataclass):
    """A positive integer setting effective from an inclusive publish-iteration boundary."""

    start_iteration: NonNegativeInt
    value: PositiveInt


@dataclass(frozen=True)
class IntSchedule:
    """Piecewise integer settings indexed by publish iteration, not optimizer step."""

    points: tuple[IntSchedulePoint, ...] = ()

    @classmethod
    def from_cli(cls, raw_schedule: str) -> "IntSchedule":
        """Parse comma-separated iteration:value pairs, sort, and validate unique boundaries.

        Whitespace-only input produces an empty schedule. Malformed/invalid
        entries raise ValueError.
        """

        raw_schedule = raw_schedule.strip()

        if not raw_schedule:
            return cls()

        points = []

        for raw_point in raw_schedule.split(","):
            start_text, value_text = raw_point.split(":", maxsplit=1)
            points.append(
                IntSchedulePoint(
                    start_iteration=int(start_text),
                    value=int(value_text),
                )
            )

        return cls(tuple(sorted(points, key=lambda point: point.start_iteration)))

    def value_at(self, iteration: int, default: int) -> int:
        """Return the last setting effective at iteration, or default before any boundary."""

        return next(
            (
                point.value
                for point in reversed(self.points)
                if point.start_iteration <= iteration
            ),
            default,
        )

    def __post_init__(self) -> None:
        """Require strictly increasing, unique iteration boundaries."""

        previous_start: int | None = None

        for point in self.points:
            if previous_start is not None and point.start_iteration <= previous_start:
                raise ValueError(
                    "integer schedule points must be sorted by unique start_iteration"
                )

            previous_start = point.start_iteration


@dataclass(frozen=True)
class ReplayConfig(ValidatedDataclass):
    """Application replay capacity, warmup, sampling, and persistence policy.

    capacity is a fleet-wide game budget rounded to full page_games-sized pages. The
    application divides it among buffers and sets the learner warmup threshold.
    The replay library receives only a local budget and optional PageStore.
    """

    _validation_prefix = "replay_"

    capacity: PositiveInt = 50000
    page_games: PositiveInt = PAGE_GAMES
    initial_replay_games: NonNegativeInt = 1
    sample_shards_per_batch: PositiveInt = 2
    persist_pages: bool = True

    def __post_init__(self) -> None:
        """Reject invalid numeric settings or warmup above the global game budget."""

        super().__post_init__()

        if self.initial_replay_games > self.capacity:
            raise ValueError(
                "replay_initial_replay_games must not exceed replay_capacity"
            )


@dataclass(frozen=True, kw_only=True)
class TrainingConfig(ValidatedDataclass):
    """Compose independently owned subsystem configurations into one run.

    ``checkpoint_dir`` may be left unset in a preset for a run-specific path;
    the launcher then requires ``--checkpoint-dir``.
    """

    checkpoint_dir: NonEmptyStr | None = None
    seed: int = 0
    replay: ReplayConfig = field(default_factory=ReplayConfig)
    learner: LearnerConfig = field(default_factory=LearnerConfig)
    mcts: MCTSConfig
    mcts_temperature_moves_schedule: IntSchedule = field(default_factory=IntSchedule)
    save_interval: PositiveInt = 10
    self_play_progress_report_interval_s: PositiveFloat = 10.0
    resume_checkpoint: str | None = None
    rdma_allow_tcp_fallback: bool = True

    def checkpoint_path(self) -> Path:
        """Return ``checkpoint_dir`` with ``~`` expanded; raise ValueError when it is unset."""

        if self.checkpoint_dir is None:
            raise ValueError(
                "checkpoint_dir is required; pass --checkpoint-dir when the preset "
                "does not set it"
            )

        return Path(self.checkpoint_dir).expanduser()

    def mcts_for_iteration(self, iteration: int) -> MCTSConfig:
        """Copy the MCTS settings with the temperature duration scheduled for iteration.

        Visits per move stay ``mcts.visits_per_move`` for the whole run.
        """

        return replace(
            self.mcts,
            temperature_moves=self.mcts_temperature_moves_schedule.value_at(
                iteration, self.mcts.temperature_moves
            ),
        )


@dataclass(frozen=True)
class RunConfig(Generic[_JobT]):
    """A Python preset's allocation settings, training settings, and game.

    Constructing this object does not allocate hosts or start training. Launcher
    CLI flags can replace individual fields without changing the preset.
    """

    job: _JobT
    training: TrainingConfig
    game: Game[Any]
