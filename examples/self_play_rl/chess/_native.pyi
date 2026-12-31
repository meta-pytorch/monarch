# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import Awaitable, Mapping, Sequence

from ..mcts_py.engine import MCTSConfig, NativeBatch, NativeStats, Predictor

CHESS_ACTION_COUNT: int
CHESS_INPUT_PLANES: int
CHESS_MOVE_COUNT_PLANE: int
CHESS_HALFMOVE_PLANE: int

class SelfPlayEngine:
    def set_checkpoint(
        self,
        predictor: Predictor,
        checkpoint_version: int,
        temperature_moves: int,
    ) -> None: ...
    @property
    def checkpoint_version(self) -> int: ...
    def snapshot(self) -> tuple[bytes, list[int]]: ...
    def take_progress(self) -> tuple[int, NativeStats]: ...
    def close(self) -> None: ...
    def next_batch(self) -> Awaitable[NativeBatch | None]: ...

def start_self_play(
    max_moves: int,
    config: MCTSConfig,
    predictor: Predictor,
    checkpoint_version: int,
    rng_seed: int,
    add_root_noise: bool,
) -> SelfPlayEngine: ...
def restore_self_play(
    max_moves: int,
    config: MCTSConfig,
    snapshot: bytes,
    predictors: Mapping[int, Predictor],
) -> SelfPlayEngine | None: ...

class SearchOutcome:
    action: int
    root_value: float
    visits_completed: int
    elapsed_s: float

class ChessSearchTree:
    def __init__(
        self,
        fen: str | None,
        moves: Sequence[str],
        predictor: object,
        c_puct: float,
        rng_seed: int,
    ) -> None: ...
    def search(
        self,
        move_time_ms: int,
        *,
        action_temperature: float,
        leaf_parallelism: int = 1,
    ) -> SearchOutcome: ...
    def search_visits(
        self,
        mcts_visits_per_move: int,
        *,
        action_temperature: float,
        leaf_parallelism: int = 1,
    ) -> SearchOutcome: ...
    def play(self, action: int, *, reuse_subtree: bool = True) -> bool: ...
    def play_uci(self, uci: str) -> bool: ...
    def action_to_uci(self, action: int) -> str: ...
    @property
    def is_terminal(self) -> bool: ...
    @property
    def white_to_move(self) -> bool: ...
    @property
    def root_visit_count(self) -> int: ...

def encode_random_positions(count: int, seed: int) -> bytes: ...
