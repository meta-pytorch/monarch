# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Mapping, Sequence, TYPE_CHECKING

import torch
import torch.nn as nn

from ..games.base import Game
from ..inference import PackedInput, PackedModelPredictor, Prediction
from ..mcts_py import MCTSConfig, Predictor, SelfPlayEngine
from ..mcts_py.search_tree import SearchTree
from ..networks import fp8_inference_available
from ..networks.residual import ResidualPolicyValueNet
from . import _native

if TYPE_CHECKING:
    from ..samples import TrainingBatch

EMPTY = 0
BLACK = 1
WHITE = -1
SUPPORTED_GO_BOARD_SIZES = (5, 9, 13, 19)
GO_HISTORY_LENGTH = 8
_FP8_CALIBRATION_POSITIONS = 2048
# On H100, FP8 self-play is 58% faster than BF16 for the 19x19 20x256 network, and
# only 3-6% faster for the 9x9 and 13x13 8x128 networks, too little for its error.
_FP8_DEFAULT_BOARD_SIZE = 19


@dataclass(frozen=True)
class GoBoardGeometry:
    """Square-board geometry and CPU gather maps for the eight Go symmetries.

    Supports 5, 9, 13, and 19 cells per side. Point actions use row-major indices;
    the final action is pass.
    """

    board_size: int
    board_cells: int = field(init=False)
    pass_action: int = field(init=False)
    symmetry_gather_indices: torch.Tensor = field(
        init=False,
        repr=False,
        compare=False,
    )

    def __post_init__(self) -> None:
        """Validate supported width and initialize cell counts and symmetry maps."""

        if self.board_size not in SUPPORTED_GO_BOARD_SIZES:
            raise ValueError(
                f"board_size must be one of {SUPPORTED_GO_BOARD_SIZES}, "
                f"got {self.board_size}"
            )

        board_cells = self.board_size * self.board_size
        object.__setattr__(self, "board_cells", board_cells)
        object.__setattr__(self, "pass_action", board_cells)
        object.__setattr__(
            self,
            "symmetry_gather_indices",
            self._make_symmetry_gather_indices(),
        )

    @property
    def num_actions(self) -> int:
        """Return board points plus one pass action."""

        return self.board_cells + 1

    def encode_history_planes(
        self,
        history_cells: torch.Tensor,
        to_plays: torch.Tensor,
        *,
        dtype: torch.dtype = torch.float32,
        memory_format: torch.memory_format = torch.preserve_format,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Encode [N, 8, size, size] histories and player IDs into 0/1 Go planes.

        Returns [N, 17, size, size] current/opponent/color features of ``dtype``
        and a boolean empty-point mask from the newest board. Output stays on
        the input device and uses the requested memory format. Shape
        mismatches raise ValueError.
        """

        expected_shape = (
            GO_HISTORY_LENGTH,
            self.board_size,
            self.board_size,
        )

        if history_cells.ndim != 4 or tuple(history_cells.shape[1:]) != expected_shape:
            raise ValueError(
                "Go history cells must have shape "
                f"[batch, {GO_HISTORY_LENGTH}, {self.board_size}, {self.board_size}]"
            )

        if to_plays.ndim != 1 or int(to_plays.shape[0]) != int(history_cells.shape[0]):
            raise ValueError("Go to-plays must have one value per history")

        players = to_plays.view(-1, 1, 1, 1)
        current = history_cells.eq(players)
        opponent = history_cells.eq(-players)
        color = players.eq(BLACK).expand(
            -1,
            1,
            self.board_size,
            self.board_size,
        )
        encoded = torch.cat((current, opponent, color), dim=1).to(
            dtype=dtype,
            memory_format=memory_format,
        )

        return encoded, history_cells[:, 0].eq(EMPTY)

    def synthetic_model_inputs(self, count: int, seed: int = 0) -> torch.Tensor:
        """Encode ``count`` random boards as [count, 17, size, size] float32 CPU model input.

        Each board has a uniform random stone density in [0, 0.7), split evenly
        between colors, repeated through the history, and a random side to move.
        The positions are not legal games; they only exercise the network's
        activation ranges (FP8 calibration). Deterministic for a given seed.
        """

        generator = torch.Generator().manual_seed(seed)
        density = torch.rand((count, 1, 1), generator=generator) * 0.7
        draw = torch.rand(
            (count, self.board_size, self.board_size), generator=generator
        )
        board = torch.where(
            draw < density / 2,
            BLACK,
            torch.where(draw < density, WHITE, EMPTY),
        ).to(torch.int8)
        to_plays = torch.where(
            torch.rand((count,), generator=generator) < 0.5, BLACK, WHITE
        ).to(torch.int8)
        history = board.unsqueeze(1).expand(-1, GO_HISTORY_LENGTH, -1, -1)
        encoded, _ = self.encode_history_planes(history, to_plays)

        return encoded

    def _make_symmetry_gather_indices(self) -> torch.Tensor:
        """Build CPU int64 [8, cells] inverse maps for rotations and reflections."""

        mappings = []

        for rotation in range(4):
            for reflect in (False, True):
                mapping = [0] * self.board_cells

                for original in range(self.board_cells):
                    row, col = divmod(original, self.board_size)
                    transformed_row, transformed_col = row, col

                    for _ in range(rotation):
                        transformed_row, transformed_col = (
                            transformed_col,
                            self.board_size - 1 - transformed_row,
                        )

                    if reflect:
                        transformed_col = self.board_size - 1 - transformed_col

                    transformed = transformed_row * self.board_size + transformed_col
                    mapping[transformed] = original

                mappings.append(mapping)

        return torch.tensor(mappings, dtype=torch.int64)


class GoPredictor(PackedModelPredictor):
    """Go policies and values for packed position histories from native search.

    Native search passes int8 histories [n, 8, size, size] (newest board
    first, black=1, white=-1, empty=0) and int8 players [n]. The result is
    float32 policies [n, cells + 1], softmaxed after occupied points are
    masked (pass stays legal), and float32 values [n] for the player to move.
    Suicide and superko are left to native search. See
    ``PackedModelPredictor`` for devices, CUDA graphs, and threading.
    """

    def __init__(
        self,
        geometry: GoBoardGeometry,
        model: nn.Module,
        *,
        max_batch_size: int,
        fp8_inference: bool,
    ) -> None:
        """Build the predictor; ``fp8_inference`` calibrates FP8 on random boards."""

        self.geometry = geometry
        board = (geometry.board_size, geometry.board_size)
        super().__init__(
            model,
            (
                PackedInput(torch.int8, (GO_HISTORY_LENGTH, *board)),
                PackedInput(torch.int8, ()),
            ),
            max_batch_size=max_batch_size,
            fp8_calibration=(
                geometry.synthetic_model_inputs(_FP8_CALIBRATION_POSITIONS)
                if fp8_inference
                else None
            ),
        )

    def __call__(
        self, position_cells: bytearray, to_plays: bytearray, batch_size: int
    ) -> Prediction:
        """Predict ``batch_size`` packed histories and players."""

        return self.predict((position_cells, to_plays), batch_size)

    def pipeline(
        self, inputs: Sequence[torch.Tensor]
    ) -> tuple[torch.Tensor, torch.Tensor]:
        """Encode histories, run the model, mask occupied points, and softmax."""

        history_cells, to_plays = inputs
        encoded, empty_points = self.geometry.encode_history_planes(
            history_cells,
            to_plays,
            dtype=self.model.input_dtype,
            memory_format=self.memory_format,
        )
        logits, values = self.model(encoded)
        logits = logits.float()
        logits[:, :-1].masked_fill_(
            ~empty_points.flatten(1), torch.finfo(logits.dtype).min
        )

        return torch.softmax(logits, dim=-1), values.float()


@dataclass(frozen=True)
class GoState:
    """Immutable board, turn, consecutive passes, and oldest-first superko history.

    Cells use black=1, white=-1, empty=0 in row-major order. The history
    includes the current board; an empty history stands for the current board
    alone. Construction does not validate geometry or rules.
    """

    board_size: int
    board: tuple[int, ...]
    to_play: int = BLACK
    consecutive_passes: int = 0
    position_history: tuple[tuple[int, ...], ...] = ()


class GoGame(Game[GoState]):
    """Configurable-size Go with pass, captures, suicide prevention, and positional superko."""

    def __init__(
        self,
        board_size: int,
        komi: float = 7.5,
        min_pass_moves: int = 8,
    ) -> None:
        """Create supported square-board rules with komi awarded to white.

        ``min_pass_moves`` forbids passing in self-play before that many moves
        of a game; rule methods (``legal_actions``, ``step``) ignore it.
        """

        if min_pass_moves < 0:
            raise ValueError("min_pass_moves must be non-negative")

        self.geometry = GoBoardGeometry(board_size)
        self.komi = komi
        self.min_pass_moves = min_pass_moves

    def __repr__(self) -> str:
        """Return a constructor-style description for logs and benchmark reports."""

        return (
            f"GoGame(board_size={self.board_size}, komi={self.komi}, "
            f"min_pass_moves={self.min_pass_moves})"
        )

    @property
    def board_size(self) -> int:
        """Return the configured square-board width."""

        return self.geometry.board_size

    @property
    def board_cells(self) -> int:
        """Return the number of playable points, excluding pass."""

        return self.geometry.board_cells

    @property
    def pass_action(self) -> int:
        """Return the final action index immediately after all board points."""

        return self.geometry.pass_action

    @property
    def num_actions(self) -> int:
        """Return the policy width: board points plus pass."""

        return self.geometry.num_actions

    @property
    def replay_layout(self) -> tuple[int, int]:
        """Return eight board histories of ``board_cells`` and ``num_actions``."""

        return GO_HISTORY_LENGTH * self.board_cells, self.num_actions

    def players(self) -> tuple[int, int]:
        """Return black=1 and white=-1 in that order."""

        return (BLACK, WHITE)

    def initial_state(self) -> GoState:
        """Return an empty board with black to play and its initial superko history."""

        empty_board = (EMPTY,) * self.board_cells

        return GoState(
            board_size=self.board_size,
            board=empty_board,
            position_history=(empty_board,),
        )

    def black_score_margin(self, state: GoState) -> float:
        """Return Black's area score minus White's, with komi, for the board as it stands.

        Area is stones plus empty regions that touch only one color. Every
        stone on the board counts as alive; no dead-stone removal is done.
        """

        return _native.go_area_score(self.board_size, state) - self.komi

    def current_player(self, state: GoState) -> int:
        """Return the stored player to move without modifying the state."""

        return state.to_play

    def player_label(self, player: int) -> str:
        """Return B/W for valid player IDs; raise ValueError for other values."""

        if player == BLACK:
            return "B"

        if player == WHITE:
            return "W"

        raise ValueError(f"unknown player {player}")

    def legal_actions(self, state: GoState) -> tuple[int, ...]:
        """Return legal point moves in ascending order plus pass; none once the game is over.

        Native rules check captures, suicide, and positional superko, exactly
        as native search does. ``min_pass_moves`` does not apply here.
        """

        return tuple(_native.go_legal_actions(self.board_size, state))

    def is_terminal(self, state: GoState) -> bool:
        """Return whether two consecutive passes have ended the game."""

        return _native.go_terminal_value(self.board_size, state, self.komi) is not None

    def terminal_value(self, state: GoState) -> float:
        """Score a terminal board by area and komi from the current player's perspective.

        Return -1/0/1 for loss/draw/win, not the score margin. Non-terminal
        states raise ValueError.
        """

        value = _native.go_terminal_value(self.board_size, state, self.komi)

        if value is None:
            raise ValueError("terminal_value requires a terminal state")

        return value

    def step(self, state: GoState, action: int) -> GoState:
        """Return the successor after pass or a legal point move, extending superko history.

        Point moves reset consecutive passes and capture surrounded groups.
        Terminal play, out-of-range actions, occupied points, suicide, and
        positional repetition raise ValueError. The input state is unchanged.
        """

        board, to_play, consecutive_passes = _native.go_step(
            self.board_size, state, action
        )
        next_board = tuple(board)

        return GoState(
            board_size=self.board_size,
            board=next_board,
            to_play=to_play,
            consecutive_passes=consecutive_passes,
            position_history=(state.position_history or (state.board,)) + (next_board,),
        )

    def encode_states(self, states: Sequence[GoState]) -> torch.Tensor:
        """Return float32 CPU [N, 17, size, size] features for ordered states.

        Encodes the current board and up to seven earlier history boards (newest
        first, padded with empty boards) as current/opponent pairs, plus the
        player-color plane. This is the history layout native search sends to
        the model. Empty input returns a correctly shaped zero-row batch.
        """

        if not states:
            return torch.empty(
                (0, GO_HISTORY_LENGTH * 2 + 1, self.board_size, self.board_size)
            )

        boards = torch.frombuffer(
            bytearray(_native.encode_go_states(self.board_size, states)),
            dtype=torch.int8,
        ).view(len(states), GO_HISTORY_LENGTH * self.board_cells)
        to_plays = torch.tensor(
            tuple(state.to_play for state in states),
            dtype=torch.int8,
        )

        return self.encode_training_boards(boards, to_plays)

    def encode_training_boards(
        self,
        boards: torch.Tensor,
        to_plays: torch.Tensor,
    ) -> torch.Tensor:
        """Encode [N, 8*cells] replay histories and player IDs into 17 float32 planes.

        Preserve the input device. Invalid history width or player shape raises
        ValueError; no symmetry or legality checks are applied.
        """

        expected_board_len = GO_HISTORY_LENGTH * self.board_cells

        if boards.ndim != 2 or int(boards.shape[1]) != expected_board_len:
            raise ValueError(
                f"Go replay boards must have {expected_board_len} history cells"
            )

        history_cells = boards.view(
            len(boards),
            GO_HISTORY_LENGTH,
            self.board_size,
            self.board_size,
        )
        encoded, _ = self.geometry.encode_history_planes(history_cells, to_plays)

        return encoded

    def synthetic_training_batch(
        self,
        batch_size: int,
        generator: torch.Generator,
    ) -> "TrainingBatch":
        """Return seeded random CPU samples in this board's replay layout.

        Boards are int8 [N, 8*cells] in {-1, 0, 1}, policies float32 [N,
        cells+1] normalized per row, and to-play/outcome vectors [N]. Positions
        need not be legal Go game histories.
        """

        from ..samples import TrainingBatch

        policies = torch.rand(
            (batch_size, self.num_actions),
            dtype=torch.float32,
            generator=generator,
        )
        policies /= policies.sum(dim=1, keepdim=True)

        return TrainingBatch(
            boards=torch.randint(
                -1,
                2,
                (batch_size, GO_HISTORY_LENGTH * self.board_cells),
                dtype=torch.int8,
                generator=generator,
            ),
            to_plays=(
                torch.randint(0, 2, (batch_size,), generator=generator) * 2 - 1
            ).to(torch.int8),
            policies=policies,
            outcomes=torch.rand(batch_size, generator=generator) * 2 - 1,
        )

    def augment_training_batch(
        self,
        batch: "TrainingBatch",
        generator: torch.Generator,
    ) -> "TrainingBatch":
        """Apply an independently sampled square symmetry to each CPU replay position.

        Transform all history boards and point policy targets together, leaving
        pass probability, player IDs, and outcomes unchanged. Those latter fields
        alias input storage. The supplied generator controls symmetry selection.
        """

        from ..samples import TrainingBatch

        expected_board_len = GO_HISTORY_LENGTH * self.board_cells

        if int(batch.boards.shape[1]) != expected_board_len:
            raise ValueError(
                f"Go replay boards must have {expected_board_len} history cells, "
                f"got {batch.boards.shape[1]}"
            )

        if int(batch.policies.shape[1]) != self.num_actions:
            raise ValueError(
                f"Go replay policies must have {self.num_actions} actions, "
                f"got {batch.policies.shape[1]}"
            )

        symmetry_indices = torch.randint(
            8,
            (len(batch),),
            generator=generator,
        )
        gather_indices = self.geometry.symmetry_gather_indices[symmetry_indices]
        history_gather_indices = gather_indices.unsqueeze(1).expand(
            -1,
            GO_HISTORY_LENGTH,
            -1,
        )
        boards = torch.gather(
            batch.boards.view(len(batch), GO_HISTORY_LENGTH, self.board_cells),
            2,
            history_gather_indices,
        ).flatten(1)
        policy_points = torch.gather(
            batch.policies[:, : self.board_cells],
            1,
            gather_indices,
        )
        policies = torch.cat(
            (policy_points, batch.policies.narrow(1, self.pass_action, 1)),
            dim=1,
        )

        return TrainingBatch(
            boards=boards,
            to_plays=batch.to_plays,
            policies=policies,
            outcomes=batch.outcomes,
        )

    def build_model(
        self,
        hidden_size: int,
        residual_blocks: int,
    ) -> nn.Module:
        """Build a CPU residual policy/value model with the supplied architecture.

        Device placement and inference preparation remain the caller's responsibility.
        """

        return ResidualPolicyValueNet(
            input_channels=GO_HISTORY_LENGTH * 2 + 1,
            board_size=self.board_size,
            num_actions=self.num_actions,
            hidden_size=hidden_size,
            residual_blocks=residual_blocks,
        )

    def create_search_tree(
        self,
        *,
        predictor: Callable[[bytearray, bytearray, int], Prediction],
        state: GoState,
        c_puct: float,
        rng: random.Random,
    ) -> SearchTree:
        """Create a persistent tree for ``state`` that calls a predictor from ``create_predictor``.

        Consumes one RNG seed. See ``SearchTree`` for search and play rules.
        """

        return SearchTree(
            _native.GoSearchTree(
                board_size=self.board_size,
                komi=self.komi,
                state=state,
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
    ) -> GoPredictor:
        """Wrap a trained model as a ``GoPredictor``; see ``Game.create_predictor``.

        ``fp8_inference=None`` uses FP8 on 19x19 boards when the model and GPU
        support it, and BF16 otherwise.
        """

        if fp8_inference is None:
            fp8_inference = (
                self.board_size == _FP8_DEFAULT_BOARD_SIZE
                and fp8_inference_available(model)
            )

        return GoPredictor(
            self.geometry,
            model,
            max_batch_size=max_batch_size,
            fp8_inference=fp8_inference,
        )

    def create_self_play_engine(
        self,
        predictor: Predictor,
        config: MCTSConfig,
        rng: random.Random,
        add_root_noise: bool,
        checkpoint_version: int,
    ) -> SelfPlayEngine:
        """Start native Go self-play with pinned checkpoints, reusable subtrees, and cohorts.

        Before ``min_pass_moves`` the root may pass only when no point move is
        legal. ``predictor`` must come from ``create_predictor``. Invalid
        settings raise ValueError here. ``config.leaf_parallelism`` pending
        leaves (virtual loss) are selected per game per batch, so fewer active
        games fill an inference batch.
        """

        return SelfPlayEngine(
            _native.start_self_play(
                self.board_size,
                self.komi,
                self.min_pass_moves,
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
            self.board_size,
            self.komi,
            self.min_pass_moves,
            config,
            snapshot,
            dict(predictors),
        )

        return SelfPlayEngine(native) if native is not None else None
