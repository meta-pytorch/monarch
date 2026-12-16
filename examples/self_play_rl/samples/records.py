# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Game identities and packed sample records shared by producers and consumers."""

from __future__ import annotations

import struct
from dataclasses import dataclass

from ..validation import NonEmptyStr, NonNegativeInt, ValidatedDataclass
from .types import PackedTrainingBatch


@dataclass(frozen=True)
class SampleGameId(ValidatedDataclass):
    """Stable identity used for routing and deduplication."""

    run_id: NonEmptyStr
    actor_rank: NonNegativeInt
    worker_index: NonNegativeInt
    episode_id: NonNegativeInt


@dataclass(frozen=True)
class SampleGame:
    """A packed game's retained positions and stable identity for deduplication."""

    positions: PackedTrainingBatch
    game_id: SampleGameId


@dataclass(frozen=True)
class SampleInsertBatch:
    """Immutable collection of games for insertion; counts precede deduplication."""

    games: tuple[SampleGame, ...]

    def __len__(self) -> int:
        """Return the number of games, not the number of positions."""

        return len(self.games)

    @property
    def position_count(self) -> int:
        """Count all packed positions across games, including duplicate identities."""

        return sum(len(game.positions) for game in self.games)

    @property
    def draw_game_count(self) -> int:
        """Count non-empty games whose first stored outcome is exactly zero."""

        return sum(
            len(game.positions) > 0
            and struct.unpack_from("=f", game.positions.outcomes)[0] == 0.0
            for game in self.games
        )
