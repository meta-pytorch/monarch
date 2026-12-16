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
    policy_target: Sequence[float]
    visit_counts: Sequence[int]
    root_value: float
    visits_completed: int
    elapsed_s: float
    inference_batches: int
    inference_items: int
    max_inference_batch_size: int

class ChessSearchTree:
    def __init__(
        self,
        position_history: Sequence[str],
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

def chess_initial_position() -> str: ...
def chess_action_to_uci(position_history: Sequence[str], action: int) -> str: ...
def chess_current_player(position_history: Sequence[str]) -> int: ...
def chess_legal_actions(position_history: Sequence[str]) -> Sequence[int]: ...
def chess_terminal_value(position_history: Sequence[str]) -> float | None: ...
def chess_uci_to_action(position_history: Sequence[str], uci: str) -> int: ...
def chess_step(
    position_history: Sequence[str],
    action: int,
) -> Sequence[str]: ...
def encode_chess_states(
    position_histories: Sequence[Sequence[str]],
) -> tuple[bytes, bytes]: ...
