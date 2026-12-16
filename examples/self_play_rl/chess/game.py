# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import functools
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Mapping, Sequence

import torch
import torch.nn as nn

from ..games.base import Game
from ..inference import PackedInput, PackedModelPredictor, Prediction
from ..mcts_py import MCTSConfig, Predictor, SelfPlayEngine
from ..mcts_py.search_tree import SearchTree
from ..networks.residual import ResidualPolicyValueNet
from ..validation import NonEmpty, NonEmptyStr, ValidatedDataclass
from . import _native

WHITE = 1
BLACK = -1
CHESS_BOARD_SIZE = 8
CHESS_BOARD_CELLS = CHESS_BOARD_SIZE * CHESS_BOARD_SIZE
CHESS_INPUT_PLANES = int(_native.CHESS_INPUT_PLANES)
CHESS_ENCODED_LEN = CHESS_INPUT_PLANES * CHESS_BOARD_CELLS
CHESS_ACTION_COUNT = int(_native.CHESS_ACTION_COUNT)
CHESS_MOVE_COUNT_PLANE = int(_native.CHESS_MOVE_COUNT_PLANE)
CHESS_HALFMOVE_PLANE = int(_native.CHESS_HALFMOVE_PLANE)
_CLOCK_PLANE_SCALE = 100.0
_FP8_CALIBRATION_POSITIONS = 2048
_FP8_CALIBRATION_MAX_PLIES = 200


@dataclass(frozen=True)
class ChessState(ValidatedDataclass):
    """Immutable non-empty FEN history, ordered oldest to current position.

    History preserves repetition and network input context. Construction checks
    non-empty strings; native rules validate their actual FEN contents.
    """

    position_history: Annotated[tuple[NonEmptyStr, ...], NonEmpty]


def normalize_chess_planes(
    packed_positions: torch.Tensor,
    dtype: torch.dtype = torch.float32,
    memory_format: torch.memory_format = torch.preserve_format,
) -> torch.Tensor:
    """Convert packed int8 rows [N, CHESS_ENCODED_LEN] to network input [N, planes, 8, 8].

    This is the single plane normalization for training batches and for the
    self-play predictor (also inside its CUDA graph), so the two cannot drift.
    The native encoder stores the move-count plane clipped to 100 and the
    halfmove-clock plane (at most 100 before the 50-move draw) as integers; both
    are divided by 100 into [0, 1]. Every other plane is 0/1 and is copied
    unchanged. Returns a new tensor of ``dtype`` on the input device; the input
    is not modified.
    """

    encoded = packed_positions.view(
        len(packed_positions),
        CHESS_INPUT_PLANES,
        CHESS_BOARD_SIZE,
        CHESS_BOARD_SIZE,
    ).to(dtype=dtype, memory_format=memory_format)
    encoded[:, CHESS_MOVE_COUNT_PLANE].div_(_CLOCK_PLANE_SCALE)
    encoded[:, CHESS_HALFMOVE_PLANE].div_(_CLOCK_PLANE_SCALE)

    return encoded


class ChessPredictor(PackedModelPredictor):
    """Chess legal-move logits and values for packed positions from native search.

    Native search passes int8 encoded positions [n, CHESS_ENCODED_LEN] and
    native-endian int32 indices ``position * CHESS_ACTION_COUNT + action``, one
    per legal action. The result is float32 logits, one per index in input
    order (native search softmaxes them), and float32 values [n] for the
    player to move. See ``PackedModelPredictor`` for devices, CUDA graphs, and
    threading.
    """

    def __init__(
        self,
        model: nn.Module,
        *,
        max_batch_size: int,
        fp8_calibration: torch.Tensor | None,
    ) -> None:
        """Build the predictor; ``fp8_calibration`` holds encoded positions for FP8."""

        super().__init__(
            model,
            (PackedInput(torch.int8, (CHESS_ENCODED_LEN,)),),
            max_batch_size=max_batch_size,
            fp8_calibration=fp8_calibration,
        )

    def __call__(
        self, position_cells: bytearray, legal_logit_indices: bytearray, batch_size: int
    ) -> Prediction:
        """Predict ``batch_size`` packed positions and select their legal-move logits."""

        return self.predict((position_cells,), batch_size, legal_logit_indices)

    def pipeline(
        self, inputs: Sequence[torch.Tensor]
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Normalize packed planes and return float32 logits [n, actions] and values."""

        (packed_positions,) = inputs
        logits, values = self.model(
            normalize_chess_planes(
                packed_positions,
                dtype=self.model.input_dtype,
                memory_format=self.memory_format,
            )
        )

        return logits.float(), values.float()

    def select(
        self, policies: torch.Tensor, values: torch.Tensor, *extra: bytearray
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Gather the logits at the call's flattened legal-logit indices."""

        (legal_logit_indices,) = extra
        indices = self.to_device(
            torch.frombuffer(legal_logit_indices, dtype=torch.int32)
        )

        return policies.flatten().index_select(0, indices), values


class ChessGame(Game[ChessState]):
    """Standard chess backed by the native rules and MCTS implementation."""

    def __init__(self, max_moves: int = 512) -> None:
        """Set a positive self-play move limit; native rules still define terminal states."""

        if max_moves <= 0:
            raise ValueError("max_moves must be positive")

        self.max_moves = max_moves

    def __repr__(self) -> str:
        """Return a constructor-style description for logs and benchmark reports."""

        return f"ChessGame(max_moves={self.max_moves})"

    @property
    def num_actions(self) -> int:
        """Return the native fixed chess policy-vector width."""

        return CHESS_ACTION_COUNT

    @property
    def replay_layout(self) -> tuple[int, int]:
        """Return ``CHESS_ENCODED_LEN`` board values and ``CHESS_ACTION_COUNT``."""

        return CHESS_ENCODED_LEN, CHESS_ACTION_COUNT

    def players(self) -> tuple[int, int]:
        """Return white=1 and black=-1 in that order."""

        return (WHITE, BLACK)

    def initial_state(self) -> ChessState:
        """Return a fresh initial-position FEN history."""

        return ChessState((_native.chess_initial_position(),))

    def current_player(self, state: ChessState) -> int:
        """Read the side to move from the current native chess position."""

        return int(_native.chess_current_player(state.position_history))

    def player_label(self, player: int) -> str:
        """Return W/B for valid player IDs; raise ValueError for unknown IDs."""

        if player == WHITE:
            return "W"

        if player == BLACK:
            return "B"

        raise ValueError(f"unknown player {player}")

    def legal_actions(self, state: ChessState) -> tuple[int, ...]:
        """Return native legal move indices for the full position/repetition history."""

        return tuple(_native.chess_legal_actions(state.position_history))

    def action_to_uci(self, state: ChessState, action: int) -> str:
        """Convert a state-relative native action to UCI coordinate move notation."""

        return _native.chess_action_to_uci(state.position_history, action)

    def uci_to_action(self, state: ChessState, uci: str) -> int:
        """Convert UCI coordinate move notation to this state's native action index."""

        return int(_native.chess_uci_to_action(state.position_history, uci))

    def is_terminal(self, state: ChessState) -> bool:
        """Return whether native chess rules produce a final value for this history."""

        return _native.chess_terminal_value(state.position_history) is not None

    def terminal_value(self, state: ChessState) -> float:
        """Return the result from the current player's perspective; reject non-terminal states."""

        value = _native.chess_terminal_value(state.position_history)

        if value is None:
            raise ValueError("terminal_value requires a terminal chess state")

        return float(value)

    def step(self, state: ChessState, action: int) -> ChessState:
        """Return the native successor history after a legal move without mutating state."""

        return ChessState(tuple(_native.chess_step(state.position_history, action)))

    def encode_states(self, states: Sequence[ChessState]) -> torch.Tensor:
        """Encode ordered FEN histories as float32 CPU planes [N, planes, 8, 8].

        Empty input returns a zero-row batch. Native encoding supplies history
        and rule features; clock planes are scaled for the network.
        """

        if not states:
            return torch.empty(
                (0, CHESS_INPUT_PLANES, CHESS_BOARD_SIZE, CHESS_BOARD_SIZE)
            )

        boards, to_plays = _native.encode_chess_states(
            tuple(state.position_history for state in states)
        )

        return self.encode_training_boards(
            torch.frombuffer(bytearray(boards), dtype=torch.int8).view(
                len(states), CHESS_ENCODED_LEN
            ),
            torch.frombuffer(bytearray(to_plays), dtype=torch.int8),
        )

    def encode_training_boards(
        self,
        boards: torch.Tensor,
        to_plays: torch.Tensor,
    ) -> torch.Tensor:
        """Validate packed replay rows and return ``normalize_chess_planes(boards)``.

        ``boards`` is int8 [N, CHESS_ENCODED_LEN]; ``to_plays`` must hold one
        value per row but is otherwise unused because the planes already encode
        the side to move. Wrong shapes raise ValueError. The result stays on the
        input device; no symmetry augmentation is applied.
        """

        if boards.ndim != 2 or int(boards.shape[1]) != CHESS_ENCODED_LEN:
            raise ValueError(
                f"chess replay boards must have {CHESS_ENCODED_LEN} encoded cells"
            )

        if to_plays.ndim != 1 or int(to_plays.shape[0]) != int(boards.shape[0]):
            raise ValueError("chess to-plays must have one value per position")

        return normalize_chess_planes(boards)

    def synthetic_model_inputs(self, count: int, seed: int = 0) -> torch.Tensor:
        """Encode ``count`` positions from uniform random games as CPU model input.

        Records every position of consecutive random games, each restarted at a
        terminal position or after 200 plies. The positions are legal but not
        realistic; they exercise the network's activation ranges (FP8
        calibration). Deterministic for a given seed; 2048 positions take ~1 s.
        """

        rng = random.Random(seed)
        states: list[ChessState] = []
        state = self.initial_state()

        while len(states) < count:
            if (
                self.is_terminal(state)
                or len(state.position_history) > _FP8_CALIBRATION_MAX_PLIES
            ):
                state = self.initial_state()

            state = self.step(state, rng.choice(self.legal_actions(state)))
            states.append(state)

        return self.encode_states(states)

    @functools.cached_property
    def _fp8_calibration_inputs(self) -> torch.Tensor:
        """Return the deterministic FP8 calibration positions, computed once per game."""

        return self.synthetic_model_inputs(_FP8_CALIBRATION_POSITIONS)

    def build_model(
        self,
        hidden_size: int,
        residual_blocks: int,
    ) -> nn.Module:
        """Build a CPU residual policy/value model with the supplied architecture.

        Device placement and inference preparation remain the caller's responsibility.
        """

        return ResidualPolicyValueNet(
            input_channels=CHESS_INPUT_PLANES,
            board_size=CHESS_BOARD_SIZE,
            num_actions=CHESS_ACTION_COUNT,
            hidden_size=hidden_size,
            residual_blocks=residual_blocks,
        )

    def create_search_tree(
        self,
        *,
        predictor: Callable[[bytearray, bytearray, int], Prediction],
        state: ChessState,
        c_puct: float,
        rng: random.Random,
    ) -> SearchTree:
        """Create a persistent tree for ``state``'s FEN history that calls a ``ChessPredictor``.

        Consumes one RNG seed. See ``SearchTree`` for search and play rules.
        """

        return SearchTree(
            _native.ChessSearchTree(
                position_history=list(state.position_history),
                predictor=predictor,
                c_puct=c_puct,
                rng_seed=rng.getrandbits(64),
            )
        )

    def create_predictor(
        self,
        model: nn.Module,
        *,
        max_batch_size: int,
        fp8_inference: bool | None = None,
    ) -> ChessPredictor:
        """Wrap a trained model as a ``ChessPredictor``; see ``Game.create_predictor``.

        ``fp8_inference=None`` uses BF16: on H100, FP8 is 2-10% slower than BF16
        for the 19x256 chess network (8x8 boards leave the FP8 kernels too
        little work per image). FP8 calibrates on positions from random games.
        """

        return ChessPredictor(
            model,
            max_batch_size=max_batch_size,
            fp8_calibration=self._fp8_calibration_inputs if fp8_inference else None,
        )

    def create_self_play_engine(
        self,
        predictor: Predictor,
        config: MCTSConfig,
        rng: random.Random,
        add_root_noise: bool,
        checkpoint_version: int,
    ) -> SelfPlayEngine:
        """Start native streaming chess games with checkpoint pinning and subtree reuse.

        Games still running after ``max_moves`` moves are adjudicated.
        ``predictor`` must come from ``create_predictor``. Invalid settings raise
        ValueError here.
        """

        return SelfPlayEngine(
            _native.start_self_play(
                self.max_moves,
                config,
                predictor,
                checkpoint_version,
                rng.getrandbits(64),
                add_root_noise,
            )
        )

    def restore_self_play_engine(
        self,
        snapshot: bytes,
        predictors: Mapping[int, Predictor],
        config: MCTSConfig,
    ) -> SelfPlayEngine | None:
        """Replay a snapshot's games and resume them with root noise.

        See ``Game.restore_self_play_engine``.
        """

        native = _native.restore_self_play(
            self.max_moves, config, snapshot, dict(predictors)
        )

        return SelfPlayEngine(native) if native is not None else None
