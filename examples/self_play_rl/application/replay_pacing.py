# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Replay-ratio pacing: how many samples the learner may draw per inserted sample.

``ReplayPacingTracker`` turns replay insertion counters into sample credit.
The leader's ``ReplayDataLoader`` owns the tracker; the learner actor restores
it from and saves it to the checkpoint field
``metadata.learner_state.replay_pacing``. This module does no I/O.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Annotated, Any

import msgspec

logger: logging.Logger = logging.getLogger(__name__)

_NonNegativeInt = Annotated[int, msgspec.Meta(ge=0)]
_NonEmptyStr = Annotated[str, msgspec.Meta(min_length=1)]


@dataclass(frozen=True)
class ReplayObservation:
    """Replay sizes and ordered counters consumed by the sample credit tracker.

    ``run_id`` and ``epoch_ids`` (one per replay actor) identify the counter
    histories. ``total_examples_added`` and ``resident_examples_by_actor``
    have one entry per replay actor, in actor order.
    """

    run_id: str
    epoch_ids: tuple[str, ...]
    total_examples_added: tuple[int, ...]
    resident_examples_by_actor: tuple[int, ...]
    resident_examples: int
    resident_games: int


class _ReplayPacingState(
    msgspec.Struct,
    frozen=True,
    forbid_unknown_fields=True,
):
    """Checkpoint schema of the tracker; field names are the on-disk keys.

    ``replay_examples_high_water`` and ``replay_epoch_ids`` have one entry per
    replay actor. A None ``target_replay_ratio`` records disabled pacing.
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


@dataclass
class ReplayPacingTracker:
    """Mutable learner-side sample reuse budget driven by replay insertion counters.

    Replay is ready once it holds the configured warmup games. After warmup,
    each inserted sample earns ``target_replay_ratio`` sample credit, bounded
    by ratio times resident samples, and each global batch spends its size.
    Credit resets when the replay identity changes. ``target_replay_ratio``
    None is the only way to disable credit; readiness still applies. This
    object does not fetch samples or synchronize access; its owner must
    serialize observations and debits.
    """

    target_replay_ratio: float | None
    replay_run_id: str | None = None
    examples_high_water: tuple[int, ...] = ()
    epoch_ids: tuple[str, ...] | None = None
    warmup_complete: bool = False
    train_sample_credit: float = 0.0

    @classmethod
    def restore(
        cls,
        saved: dict[str, Any] | None,
        target_replay_ratio: float | None,
    ) -> ReplayPacingTracker:
        """Restore a ``to_checkpoint`` dictionary, or start fresh if it is None.

        A switch to/from disabled pacing resets the entire tracker. Changing
        between finite ratios keeps identity and warmup but clears credit.
        An invalid dictionary raises ValueError.
        """

        if saved is None:
            return cls(target_replay_ratio)

        try:
            state = msgspec.convert(saved, type=_ReplayPacingState, strict=True)
        except msgspec.ValidationError as error:
            raise ValueError(f"invalid replay pacing checkpoint: {error}") from error

        credit = state.train_sample_credit

        if state.target_replay_ratio != target_replay_ratio:
            logger.warning(
                "learner replay ratio changed; reset restored credit "
                f"checkpoint={state.target_replay_ratio} "
                f"configured={target_replay_ratio}"
            )

            if state.target_replay_ratio is None or target_replay_ratio is None:
                return cls(target_replay_ratio)

            credit = 0.0

        return cls(
            target_replay_ratio=target_replay_ratio,
            replay_run_id=state.replay_run_id,
            examples_high_water=state.replay_examples_high_water,
            epoch_ids=state.replay_epoch_ids,
            warmup_complete=state.warmup_complete,
            train_sample_credit=credit,
        )

    def to_checkpoint(self) -> dict[str, Any] | None:
        """Return plain builtins for the checkpoint, or None before any replay run is observed."""

        if self.replay_run_id is None or self.epoch_ids is None:
            return None

        return msgspec.to_builtins(
            _ReplayPacingState(
                target_replay_ratio=self.target_replay_ratio,
                train_sample_credit=self.train_sample_credit,
                replay_run_id=self.replay_run_id,
                warmup_complete=self.warmup_complete,
                replay_examples_high_water=self.examples_high_water,
                replay_epoch_ids=self.epoch_ids,
            )
        )

    def observe(
        self,
        observation: ReplayObservation,
        replay_is_ready: bool,
    ) -> tuple[int, ...] | None:
        """Apply replay progress, warmup, identity changes, and counter rollback.

        Returns the prior high-water vector when same-epoch rollback invalidates
        positive credit; otherwise returns None. First observations establish a
        baseline and do not credit all existing replay positions.
        """

        current = observation.total_examples_added
        identity_matches = (
            self.replay_run_id == observation.run_id
            and self.epoch_ids == observation.epoch_ids
        )
        previous = self.examples_high_water if identity_matches else current
        counters = tuple(zip(current, previous, strict=True))
        deltas = tuple(value - prior for value, prior in counters)
        counter_rollback = identity_matches and any(delta < 0 for delta in deltas)
        prior_credit = self.train_sample_credit if identity_matches else 0.0
        credit = prior_credit
        was_warm = self.warmup_complete if identity_matches else False
        gained_examples = (
            sum(max(0, delta) for delta in deltas)
            if identity_matches and was_warm and replay_is_ready
            else 0
        )
        lost_examples = (
            sum(max(0, -delta) for delta in deltas)
            if identity_matches and was_warm
            else 0
        )

        if self.target_replay_ratio is not None:
            credit = max(
                0.0,
                min(
                    self.target_replay_ratio * observation.resident_examples,
                    credit
                    + self.target_replay_ratio * (gained_examples - lost_examples),
                ),
            )

        self.replay_run_id = observation.run_id
        self.examples_high_water = (
            current
            if counter_rollback
            else tuple(max(value, prior) for value, prior in counters)
        )
        self.epoch_ids = observation.epoch_ids
        self.warmup_complete = was_warm or replay_is_ready
        self.train_sample_credit = credit

        return previous if counter_rollback and prior_credit > 0 else None

    def admits_batch(
        self,
        batch_size: int,
        *,
        replay_is_ready: bool,
    ) -> bool:
        """Check readiness and, if pacing is enabled, credit; do not consume credit."""

        if not replay_is_ready:
            return False

        if self.target_replay_ratio is None:
            return True

        return self.train_sample_credit >= batch_size

    def debit_batch(self, batch_size: int) -> None:
        """Consume sampled-position credit, clamping at zero; skip if pacing is disabled."""

        if self.target_replay_ratio is not None:
            self.train_sample_credit = max(
                0.0,
                self.train_sample_credit - batch_size,
            )
