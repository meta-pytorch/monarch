# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import Awaitable, Mapping, Protocol, Sequence

from ..mcts_py.engine import MCTSConfig, NativeBatch, NativeStats, Predictor

class GoStateFields(Protocol):
    """Any object with the fields of ``self_play_rl.go.game.GoState``."""

    @property
    def board(self) -> Sequence[int]: ...
    @property
    def to_play(self) -> int: ...
    @property
    def consecutive_passes(self) -> int: ...
    @property
    def position_history(self) -> Sequence[Sequence[int]]: ...

class SearchOutcome:
    action: int
    policy_target: Sequence[float]
    visit_counts: Sequence[int]
    root_value: float
    visits_completed: int
    elapsed_s: float
    inference_batches: int
    inference_items: int
    max_inference_batch_size: int

class GoSearchTree:
    def __init__(
        self,
        board_size: int,
        komi: float,
        state: GoStateFields,
        predictor: object,
        c_puct: float,
        rng_seed: int,
    ) -> None: ...
    def search(
        self,
        move_time_ms: int,
        leaf_parallelism: int,
        action_temperature: float,
    ) -> SearchOutcome: ...
    def search_visits(
        self,
        mcts_visits_per_move: int,
        leaf_parallelism: int,
        action_temperature: float,
    ) -> SearchOutcome: ...
    def play(self, action: int, reuse_subtree: bool) -> bool: ...
    @property
    def root_visit_count(self) -> int: ...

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
    board_size: int,
    komi: float,
    min_pass_moves: int,
    config: MCTSConfig,
    predictor: Predictor,
    checkpoint_version: int,
    rng_seed: int,
    add_root_noise: bool,
) -> SelfPlayEngine: ...
def restore_self_play(
    board_size: int,
    komi: float,
    min_pass_moves: int,
    config: MCTSConfig,
    snapshot: bytes,
    predictors: Mapping[int, Predictor],
) -> SelfPlayEngine | None: ...
def go_legal_actions(board_size: int, state: GoStateFields) -> list[int]: ...
def go_step(
    board_size: int, state: GoStateFields, action: int
) -> tuple[list[int], int, int]: ...
def go_terminal_value(
    board_size: int, state: GoStateFields, komi: float
) -> float | None: ...
def go_area_score(board_size: int, state: GoStateFields) -> int: ...
def encode_go_states(board_size: int, states: Sequence[GoStateFields]) -> bytes: ...
