# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from typing import Awaitable, Mapping, Sequence

from ..mcts_py.engine import MCTSConfig, NativeBatch, NativeStats, Predictor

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
        moves: Sequence[int],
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
    def is_terminal(self) -> bool: ...
    @property
    def black_to_move(self) -> bool: ...
    @property
    def black_score_margin(self) -> float: ...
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
