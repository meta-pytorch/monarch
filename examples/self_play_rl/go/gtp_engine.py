# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""GTP engine that plays a trusted Go checkpoint with leaf-parallel MCTS.

Run ``python -m self_play_rl.go.gtp_engine --checkpoint PATH
--board-size N`` under a GTP match runner such as gogui-twogtp or gomill. The
runner owns openings, clocks, scoring, and statistics; this process owns one
game at a time.

Supported commands: ``protocol_version``, ``name``, ``version``,
``known_command``, ``list_commands``, ``boardsize``, ``clear_board``,
``komi``, ``play``, ``genmove``, ``undo``, ``final_score``,
``time_settings``, ``time_left``, and ``quit``. The engine never resigns.
Moves must alternate; handicap and setup stones are not supported.
``final_score`` is the area score of the board as it stands, with every
stone counted as alive, so use a referee engine to score unfinished games.
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TextIO

import torch

from ..checkpoints import load_model
from ..mcts_py import SearchTree
from ..networks import default_device
from .game import GoGame, GoPredictor, SUPPORTED_GO_BOARD_SIZES
from .gtp import GtpCodec

logger: logging.Logger = logging.getLogger(__name__)

_DEFAULT_MOVES_LEFT = 30
_MOVE_OVERHEAD_MS = 50


class GtpError(Exception):
    """A command failure reported to the runner as a ``?`` response."""


class GtpEngine:
    """GTP command handler around one persistent MCTS tree.

    ``play`` and ``genmove`` advance the tree and keep the searched subtree.
    ``clear_board``, ``komi``, and ``undo`` rebuild it.
    """

    def __init__(
        self,
        board_size: int,
        komi: float,
        predictor: GoPredictor,
        *,
        c_puct: float,
        leaf_parallelism: int,
        default_visits: int,
        rng_seed: int,
        out: TextIO,
    ) -> None:
        """Start an empty board; the predictor's model must match board_size."""

        self._board_size = board_size
        self._predictor = predictor
        self._c_puct = c_puct
        self._leaf_parallelism = leaf_parallelism
        self._default_visits = default_visits
        self._rng = random.Random(rng_seed)
        self._out = out
        self._time_left_ms: dict[int, tuple[int, int]] = {}
        self._commands: dict[str, Callable[[Sequence[str]], str]] = {
            "protocol_version": lambda _: "2",
            "name": lambda _: "self_play_rl",
            "version": lambda _: "1",
            "known_command": lambda args: str(
                bool(args) and args[0] in self._commands
            ).lower(),
            "list_commands": lambda _: "\n".join(self._commands),
            "boardsize": self._boardsize,
            "clear_board": lambda _: self._reset(self._game.komi, []),
            "komi": lambda args: self._reset(float(args[0]), self._moves),
            "play": self._play,
            "genmove": self._genmove,
            "undo": self._undo,
            "final_score": self._final_score,
            "time_settings": lambda _: "",
            "time_left": self._time_left,
            "quit": lambda _: "",
        }
        self._reset(komi, [])

    def handle(self, line: str) -> bool:
        """Answer one command line and return False after ``quit``."""

        tokens = line.split("#", 1)[0].split()
        if not tokens:
            return True

        command_id = tokens.pop(0) if tokens[0].isdigit() else ""
        if not tokens:
            return True

        command, arguments = tokens[0], tokens[1:]
        handler = self._commands.get(command)
        try:
            if handler is None:
                raise GtpError("unknown command")
            self._send(f"={command_id} {handler(arguments)}")
        except (GtpError, ValueError, IndexError) as error:
            self._send(f"?{command_id} {error}")
        return command != "quit"

    def _reset(self, komi: float, moves: Sequence[int]) -> str:
        """Replay moves on an empty board with komi and start a fresh tree."""

        self._game = GoGame(board_size=self._board_size, komi=komi)
        self._codec = GtpCodec.for_game(self._game)
        state = self._game.initial_state()
        for action in moves:
            state = self._game.step(state, action)
        self._state = state
        self._moves = list(moves)
        self._tree: SearchTree | None = (
            None
            if self._game.is_terminal(state)
            else self._game.create_search_tree(
                predictor=self._predictor,
                state=state,
                c_puct=self._c_puct,
                rng=self._rng,
            )
        )
        return ""

    def _boardsize(self, arguments: Sequence[str]) -> str:
        if int(arguments[0]) != self._board_size:
            raise GtpError("unacceptable size")
        return self._reset(self._game.komi, [])

    def _player(self, color: str) -> int:
        """Map a GTP color to a player and require that player to be on move."""

        labels = {"b": "B", "black": "B", "w": "W", "white": "W"}
        label = labels.get(color.lower())
        if label is None:
            raise GtpError(f"invalid color {color}")
        player = next(
            player
            for player in self._game.players()
            if self._game.player_label(player) == label
        )
        if player != self._game.current_player(self._state):
            raise GtpError("moves must alternate")
        return player

    def _apply(self, action: int) -> None:
        """Play a legal action and advance the tree to keep its subtree."""

        if action not in self._game.legal_actions(self._state):
            raise GtpError("illegal move")
        if self._tree is not None:
            self._tree.play(action)
        self._state = self._game.step(self._state, action)
        self._moves.append(action)
        if self._game.is_terminal(self._state):
            self._tree = None

    def _play(self, arguments: Sequence[str]) -> str:
        self._player(arguments[0])
        self._apply(self._codec.vertex_to_action(arguments[1]))
        return ""

    def _genmove(self, arguments: Sequence[str]) -> str:
        player = self._player(arguments[0])
        tree = self._tree
        if tree is None:
            return "pass"

        move_time_ms = self._move_time_ms(player)
        if move_time_ms is None:
            searched = tree.search_visits(
                mcts_visits_per_move=self._default_visits,
                leaf_parallelism=self._leaf_parallelism,
                action_temperature=0.0,
            )
        else:
            searched = tree.search(
                move_time_ms=move_time_ms,
                leaf_parallelism=self._leaf_parallelism,
                action_temperature=0.0,
            )
        logger.info(
            "visits=%d elapsed_s=%.3f value=%.3f",
            searched.visits_completed,
            searched.elapsed_s,
            searched.result.root_value,
        )
        self._apply(searched.result.action)
        return self._codec.action_to_vertex(searched.result.action)

    def _undo(self, _: Sequence[str]) -> str:
        if not self._moves:
            raise GtpError("cannot undo")
        return self._reset(self._game.komi, self._moves[:-1])

    def _final_score(self, _: Sequence[str]) -> str:
        margin = self._game.black_score_margin(self._state)
        if margin == 0:
            return "0"
        return f"B+{margin:g}" if margin > 0 else f"W+{-margin:g}"

    def _time_left(self, arguments: Sequence[str]) -> str:
        """Record a player's remaining seconds and byo-yomi stones from the runner."""

        player = next(
            (
                player
                for player in self._game.players()
                if self._game.player_label(player) == arguments[0][:1].upper()
            ),
            None,
        )
        if player is None:
            raise GtpError("invalid color")
        self._time_left_ms[player] = (
            int(float(arguments[1]) * 1000),
            int(arguments[2]),
        )
        return ""

    def _move_time_ms(self, player: int) -> int | None:
        """Return a per-move budget from ``time_left``, or None to use the visit budget.

        In byo-yomi the budget is the period time over its stones; otherwise it
        is the remaining time over 30 moves. A 50 ms overhead is kept back.
        """

        if player not in self._time_left_ms:
            return None
        remaining_ms, stones = self._time_left_ms[player]
        budget = remaining_ms / (stones if stones > 0 else _DEFAULT_MOVES_LEFT)
        return max(1, int(budget) - _MOVE_OVERHEAD_MS)

    def _send(self, response: str) -> None:
        """Write one response and its blank terminator line, then flush."""

        self._out.write(response.rstrip(" ") + "\n\n")
        self._out.flush()


def _parser() -> argparse.ArgumentParser:
    """Build the engine command-line parser."""

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument(
        "--board-size", type=int, required=True, choices=SUPPORTED_GO_BOARD_SIZES
    )
    parser.add_argument("--komi", type=float, default=7.5)
    parser.add_argument("--device", type=str, default=default_device())
    parser.add_argument("--c-puct", type=float, default=1.5)
    parser.add_argument("--leaf-parallelism", type=int, default=16)
    parser.add_argument(
        "--visits",
        type=int,
        default=800,
        help="Visit budget per move when the runner sends no time_left.",
    )
    parser.add_argument("--rng-seed", type=int, default=0)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Load the checkpoint, then serve GTP on stdin and stdout until ``quit`` or EOF.

    Logs go to stderr because stdout carries the protocol.
    """

    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    args = _parser().parse_args(argv)
    if args.leaf_parallelism <= 0 or args.visits <= 0:
        raise ValueError("--leaf-parallelism and --visits must be positive")

    game = GoGame(board_size=args.board_size, komi=args.komi)
    model = load_model(args.checkpoint, game, torch.device(args.device))
    predictor = game.create_predictor(model, max_batch_size=args.leaf_parallelism)
    logger.info("loaded %s on %s", args.checkpoint, args.device)

    engine = GtpEngine(
        args.board_size,
        args.komi,
        predictor,
        c_puct=args.c_puct,
        leaf_parallelism=args.leaf_parallelism,
        default_visits=args.visits,
        rng_seed=args.rng_seed,
        out=sys.stdout,
    )
    for line in sys.stdin:
        if not engine.handle(line):
            break


if __name__ == "__main__":
    main()
