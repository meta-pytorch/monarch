# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""UCI engine that plays a trusted chess checkpoint with leaf-parallel MCTS.

Run ``python -m self_play_rl.chess.uci_engine --checkpoint PATH``
under a UCI match runner such as fastchess or cutechess-cli. The runner owns
openings, clocks, adjudication, and statistics; this process owns one game at
a time.

Supported commands: ``uci``, ``isready``, ``ucinewgame``, ``position``,
``go``, ``stop``, and ``quit``. Search is synchronous, so ``stop`` and
``ponderhit`` are no-ops and ``go infinite`` uses the default visit budget.
Options come from the command line; ``setoption`` is ignored.
"""

from __future__ import annotations

import argparse
import logging
import math
import random
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

import torch

from ..checkpoints import load_model
from ..mcts_py import SearchTree
from ..networks import default_device
from .game import ChessGame, ChessPredictor, ChessState, WHITE

logger: logging.Logger = logging.getLogger(__name__)

_DEFAULT_MOVES_TO_GO = 30
_MOVE_OVERHEAD_MS = 50
_INCREMENT_SHARE = 0.75


@dataclass(frozen=True)
class SearchLimit:
    """Exactly one of a visit budget or a per-move time budget in milliseconds."""

    visits: int | None = None
    move_time_ms: int | None = None


def parse_go(
    tokens: Sequence[str], *, white_to_move: bool, default_visits: int
) -> SearchLimit:
    """Map UCI ``go`` arguments to a search limit.

    Priority: ``nodes``, then ``movetime``, then the side-to-move clock, then
    default_visits. The clock budget is remaining time over ``movestogo`` (30
    when absent) plus 75% of the increment, minus a 50 ms overhead, at least
    1 ms. Unknown tokens are ignored.
    """

    values: dict[str, int] = {}
    for key, value in zip(tokens, tokens[1:]):
        if key in {"nodes", "movetime", "wtime", "btime", "winc", "binc", "movestogo"}:
            values[key] = int(value)

    if "nodes" in values:
        return SearchLimit(visits=max(1, values["nodes"]))
    if "movetime" in values:
        return SearchLimit(move_time_ms=max(1, values["movetime"]))

    remaining = values.get("wtime" if white_to_move else "btime")
    if remaining is None:
        return SearchLimit(visits=default_visits)

    increment = values.get("winc" if white_to_move else "binc", 0)
    moves_to_go = values.get("movestogo") or _DEFAULT_MOVES_TO_GO
    budget = remaining / moves_to_go + _INCREMENT_SHARE * increment
    budget = min(budget, remaining - _MOVE_OVERHEAD_MS) - _MOVE_OVERHEAD_MS
    return SearchLimit(move_time_ms=max(1, int(budget)))


def value_to_centipawns(value: float) -> int:
    """Map a side-to-move value in [-1, 1] to centipawns with Lc0's tangent curve."""

    clipped = max(-0.999, min(0.999, value))
    return round(111.714640912 * math.tan(1.5620688421 * clipped))


class UciEngine:
    """UCI command handler around one persistent MCTS tree.

    A ``position`` command that extends the previous one with more moves
    advances the tree and keeps the searched subtree, as the batched
    evaluators do. Any other position rebuilds the tree.
    """

    def __init__(
        self,
        game: ChessGame,
        predictor: ChessPredictor,
        *,
        c_puct: float,
        leaf_parallelism: int,
        default_visits: int,
        rng_seed: int,
        out: TextIO,
    ) -> None:
        """Store search settings; the first ``position`` command creates the tree."""

        self._game = game
        self._predictor = predictor
        self._c_puct = c_puct
        self._leaf_parallelism = leaf_parallelism
        self._default_visits = default_visits
        self._rng = random.Random(rng_seed)
        self._out = out
        self._start_fen = game.initial_state().position_history[0]
        self._fen = self._start_fen
        self._moves: list[str] = []
        self._state = game.initial_state()
        self._tree: SearchTree | None = None

    def handle(self, line: str) -> bool:
        """Run one command line and return False after ``quit``."""

        tokens = line.split()
        if not tokens:
            return True

        command, arguments = tokens[0], tokens[1:]
        if command == "uci":
            self._send("id name self_play_rl")
            self._send("id author Monarch Self-Play RL")
            self._send("uciok")
        elif command == "isready":
            self._send("readyok")
        elif command == "ucinewgame":
            self._tree = None
        elif command == "position":
            self._position(arguments)
        elif command == "go":
            self._go(arguments)
        elif command == "quit":
            return False
        return True

    def _position(self, arguments: Sequence[str]) -> None:
        """Set the position from ``startpos`` or ``fen <6 fields>``, then ``moves``."""

        if "moves" in arguments:
            split = arguments.index("moves")
            setup, moves = arguments[:split], list(arguments[split + 1 :])
        else:
            setup, moves = arguments, []

        if setup[:1] == ["startpos"]:
            fen = self._start_fen
        elif setup[:1] == ["fen"]:
            fen = " ".join(setup[1:])
        else:
            raise ValueError(f"unsupported UCI position: {' '.join(arguments)}")

        tree = self._tree
        if (
            tree is not None
            and fen == self._fen
            and moves[: len(self._moves)] == self._moves
        ):
            for uci in moves[len(self._moves) :]:
                action = self._game.uci_to_action(self._state, uci)
                tree.play(action)
                self._state = self._game.step(self._state, action)
            self._moves = moves
        else:
            self._rebuild(fen, moves)

    def _rebuild(self, fen: str, moves: list[str]) -> SearchTree:
        """Replay moves from fen and replace the tree with a fresh one."""

        state = ChessState((fen,))
        for uci in moves:
            state = self._game.step(state, self._game.uci_to_action(state, uci))
        tree = self._game.create_search_tree(
            predictor=self._predictor,
            state=state,
            c_puct=self._c_puct,
            rng=self._rng,
        )
        self._fen, self._moves, self._state, self._tree = fen, moves, state, tree
        return tree

    def _go(self, arguments: Sequence[str]) -> None:
        """Search the current position and print ``info`` and ``bestmove``."""

        if self._game.is_terminal(self._state):
            self._send("bestmove 0000")
            return

        tree = self._tree or self._rebuild(self._fen, self._moves)
        white_to_move = self._game.current_player(self._state) == WHITE
        limit = parse_go(
            arguments,
            white_to_move=white_to_move,
            default_visits=self._default_visits,
        )
        if limit.move_time_ms is not None:
            searched = tree.search(
                move_time_ms=limit.move_time_ms,
                leaf_parallelism=self._leaf_parallelism,
                action_temperature=0.0,
            )
        else:
            searched = tree.search_visits(
                mcts_visits_per_move=limit.visits or self._default_visits,
                leaf_parallelism=self._leaf_parallelism,
                action_temperature=0.0,
            )

        move = self._game.action_to_uci(self._state, searched.result.action)
        elapsed_ms = max(1, round(searched.elapsed_s * 1000))
        self._send(
            f"info depth 1 nodes {searched.visits_completed} time {elapsed_ms} "
            f"nps {searched.visits_completed * 1000 // elapsed_ms} "
            f"score cp {value_to_centipawns(searched.result.root_value)} pv {move}"
        )
        self._send(f"bestmove {move}")

    def _send(self, line: str) -> None:
        """Write one protocol line and flush so the runner sees it at once."""

        self._out.write(line + "\n")
        self._out.flush()


def _parser() -> argparse.ArgumentParser:
    """Build the engine command-line parser."""

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument("--device", type=str, default=default_device())
    parser.add_argument("--c-puct", type=float, default=1.5)
    parser.add_argument("--leaf-parallelism", type=int, default=16)
    parser.add_argument(
        "--visits",
        type=int,
        default=800,
        help="Visit budget when go supplies no nodes, movetime, or clock.",
    )
    parser.add_argument("--rng-seed", type=int, default=0)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    """Load the checkpoint, then serve UCI on stdin and stdout until ``quit`` or EOF.

    Logs go to stderr because stdout carries the protocol.
    """

    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    args = _parser().parse_args(argv)
    if args.leaf_parallelism <= 0 or args.visits <= 0:
        raise ValueError("--leaf-parallelism and --visits must be positive")

    game = ChessGame()
    model = load_model(args.checkpoint, game, torch.device(args.device))
    predictor = game.create_predictor(model, max_batch_size=args.leaf_parallelism)
    logger.info("loaded %s on %s", args.checkpoint, args.device)

    engine = UciEngine(
        game,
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
