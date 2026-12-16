# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import asyncio
import random
import threading
import unittest

import torch
import torch.nn as nn
from later.unittest import TestCase as AsyncTestCase
from self_play_rl.chess import _native
from self_play_rl.chess.game import (
    CHESS_ACTION_COUNT,
    CHESS_BOARD_SIZE,
    CHESS_ENCODED_LEN,
    CHESS_INPUT_PLANES,
    ChessGame,
    ChessState,
)
from self_play_rl.mcts_py import MCTSConfig, SelfPlayEngine

_STREAM_CONFIG = MCTSConfig(
    visits_per_move=2,
    c_puct=1.5,
    temperature_moves=0,
    dirichlet_alpha=0.3,
    dirichlet_epsilon=0.25,
    worker_threads=1,
    inference_batch_size=1,
    inference_batch_timeout_us=0,
    inference_queue_capacity=1,
    max_active_games_per_worker=1,
)


async def _drain(engine: SelfPlayEngine) -> None:
    """Consume batches until the engine closes, so its workers never block on output."""

    async for _ in engine:
        pass


class _ChessPredictor:
    def __init__(self, *, block_first_call: bool = False) -> None:
        self.block_first_call = block_first_call
        self.entered = threading.Event()
        self.release = threading.Event()
        self.calls = 0
        self.batch_sizes: list[int] = []

    def __call__(
        self,
        position_cells: bytearray,
        legal_logit_indices: bytearray,
        batch_size: int,
    ) -> tuple[object, object]:
        del position_cells
        self.calls += 1
        self.batch_sizes.append(batch_size)

        if self.block_first_call and self.calls == 1:
            self.entered.set()

            if not self.release.wait(timeout=10.0):
                raise TimeoutError("timed out waiting to release chess predictor")

        legal_action_count = len(legal_logit_indices) // 4

        return (
            torch.zeros(legal_action_count, dtype=torch.float32).numpy(),
            torch.zeros(batch_size, dtype=torch.float32).numpy(),
        )


class _RecordingModel(nn.Module):
    """Record each input batch and return logit ``i`` for flat policy index ``i``."""

    def __init__(self) -> None:
        super().__init__()
        self.scale = nn.Parameter(torch.ones(()))
        self.inputs: list[torch.Tensor] = []

    def forward(self, encoded: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        self.inputs.append(encoded.clone())
        batch_size = len(encoded)
        logits = torch.arange(batch_size * CHESS_ACTION_COUNT, dtype=torch.float32)

        return (
            logits.view(batch_size, CHESS_ACTION_COUNT) * self.scale,
            torch.full((batch_size,), 0.5),
        )


def _packed_states(states: list[ChessState]) -> tuple[torch.Tensor, torch.Tensor]:
    """Return native int8 planes [N, CHESS_ENCODED_LEN] and int8 players [N]."""

    boards, to_plays = _native.encode_chess_states(
        [state.position_history for state in states]
    )

    return (
        torch.frombuffer(bytearray(boards), dtype=torch.int8).view(
            len(states), CHESS_ENCODED_LEN
        ),
        torch.frombuffer(bytearray(to_plays), dtype=torch.int8),
    )


def _play(game: ChessGame, moves: list[str]) -> ChessState:
    """Play UCI moves from the initial position."""

    state = game.initial_state()

    for uci in moves:
        state = game.step(state, game.uci_to_action(state, uci))

    return state


class ChessEncodingTest(unittest.TestCase):
    def test_predictor_sees_the_training_encoding(self) -> None:
        game = ChessGame()
        states = [
            game.initial_state(),
            _play(game, ["e2e4"]),
            _play(game, ["g1f3", "g8f6", "f3g1", "f6g8"]),
        ]
        boards, to_plays = _packed_states(states)
        legal_indices = torch.tensor(
            [
                row * CHESS_ACTION_COUNT + action
                for row, state in enumerate(states)
                for action in game.legal_actions(state)
            ],
            dtype=torch.int32,
        )
        model = _RecordingModel()
        predictor = game.create_predictor(model, max_batch_size=len(states))

        legal_logits, values = predictor(
            bytearray(boards.numpy().tobytes()),
            bytearray(legal_indices.numpy().tobytes()),
            len(states),
        )

        (inference_input,) = model.inputs
        self.assertTrue(
            torch.equal(game.encode_training_boards(boards, to_plays), inference_input)
        )
        self.assertTrue(torch.equal(game.encode_states(states), inference_input))
        self.assertEqual(
            legal_indices.float().tolist(), torch.as_tensor(legal_logits).tolist()
        )
        self.assertEqual([0.5] * len(states), torch.as_tensor(values).tolist())


class ChessGameTest(unittest.TestCase):
    def test_native_search_tree_reuses_the_selected_subtree(self) -> None:
        game = ChessGame()
        state = game.initial_state()
        tree = game.create_search_tree(
            predictor=_ChessPredictor(),
            state=state,
            c_puct=1.5,
            rng=random.Random(0),
        )

        searched = tree.search_visits(mcts_visits_per_move=8, action_temperature=0.0)
        reused = tree.play(searched.result.action)
        retained_visits = tree.root_visit_count

        self.assertTrue(reused)
        self.assertGreater(retained_visits, 0)

        tree.search_visits(mcts_visits_per_move=4, action_temperature=0.0)

        self.assertEqual(retained_visits + 4, tree.root_visit_count)

    def test_native_search_tree_resets_an_unsearched_root(self) -> None:
        game = ChessGame()
        state = game.initial_state()
        tree = game.create_search_tree(
            predictor=_ChessPredictor(),
            state=state,
            c_puct=1.5,
            rng=random.Random(0),
        )
        action = game.uci_to_action(state, "e2e4")

        reused = tree.play(action)

        self.assertFalse(reused)
        self.assertEqual(0, tree.root_visit_count)

    def test_native_search_tree_runs_exact_parallel_visit_budget(self) -> None:
        game = ChessGame()
        state = game.initial_state()
        predictor = _ChessPredictor()
        tree = game.create_search_tree(
            predictor=predictor,
            state=state,
            c_puct=1.5,
            rng=random.Random(0),
        )

        parallel_result = tree.search_visits(
            mcts_visits_per_move=6,
            leaf_parallelism=4,
            action_temperature=0.0,
        )

        self.assertEqual(6, parallel_result.visits_completed)
        self.assertEqual(6, tree.root_visit_count)
        self.assertEqual([1, 4, 2], predictor.batch_sizes)


class ChessSelfPlayEngineTest(AsyncTestCase):
    async def test_engine_adopts_checkpoint_between_games(self) -> None:
        game = ChessGame(max_moves=2)
        first_predictor = _ChessPredictor(block_first_call=True)
        second_predictor = _ChessPredictor()
        engine = game.create_self_play_engine(
            predictor=first_predictor,
            config=_STREAM_CONFIG,
            rng=random.Random(0),
            add_root_noise=False,
            checkpoint_version=0,
        )

        try:
            entered = await asyncio.to_thread(first_predictor.entered.wait, 10.0)
            self.assertTrue(entered)
            engine.set_checkpoint(second_predictor, 1, 0)
            first_predictor.release.set()
            first_batch = await asyncio.wait_for(anext(engine), timeout=10.0)
            second_batch = await asyncio.wait_for(anext(engine), timeout=10.0)
        finally:
            first_predictor.release.set()
            engine.close()

        self.assertGreater(first_predictor.calls, 0)
        self.assertGreater(second_predictor.calls, 0)
        self.assertEqual(1, len(first_batch.games))
        self.assertEqual(1, len(second_batch.games))

    async def test_engine_emits_packed_training_examples(self) -> None:
        game = ChessGame(max_moves=1)
        model = game.build_model(16, 1)
        engine = game.create_self_play_engine(
            predictor=game.create_predictor(model, max_batch_size=1),
            config=_STREAM_CONFIG,
            rng=random.Random(0),
            add_root_noise=False,
            checkpoint_version=0,
        )

        try:
            batch = await asyncio.wait_for(anext(engine), timeout=10.0)
        finally:
            engine.close()

        self.assertEqual(1, len(batch.games))
        examples = batch.games[0].examples
        self.assertEqual(1, examples.sample_count)
        self.assertEqual(CHESS_INPUT_PLANES * CHESS_BOARD_SIZE**2, examples.board_len)
        self.assertEqual(CHESS_ACTION_COUNT, examples.policy_len)
        initial_boards, initial_to_plays = _native.encode_chess_states(
            [game.initial_state().position_history]
        )
        self.assertEqual(initial_boards, bytes(examples.boards))
        self.assertEqual(initial_to_plays, bytes(examples.to_plays))

    async def test_engine_recovers_its_games_from_a_snapshot(self) -> None:
        """Snapshot live games across a checkpoint swap, then restore and play them."""

        game = ChessGame(max_moves=4)
        engine = game.create_self_play_engine(
            predictor=_ChessPredictor(),
            config=_STREAM_CONFIG,
            rng=random.Random(0),
            add_root_noise=True,
            checkpoint_version=0,
        )
        drain = None
        snapshot = None

        try:
            await asyncio.wait_for(anext(engine), timeout=10.0)
            engine.set_checkpoint(_ChessPredictor(), 1, 0)
            await asyncio.wait_for(anext(engine), timeout=10.0)
            drain = asyncio.create_task(_drain(engine))
            snapshot = await asyncio.to_thread(engine.snapshot)
        finally:
            engine.close()

            if drain is not None:
                await drain

        if snapshot is None:
            self.fail("the live games should snapshot")

        self.assertIn(1, snapshot.checkpoint_versions)
        predictors = {
            version: _ChessPredictor() for version in snapshot.checkpoint_versions
        }
        other_limit = ChessGame(max_moves=5).restore_self_play_engine(
            snapshot.data, predictors, _STREAM_CONFIG
        )

        if other_limit is None:
            self.fail("a snapshot written with another move limit should restore")

        other_limit.close()
        restored = game.restore_self_play_engine(
            snapshot.data, predictors, _STREAM_CONFIG
        )

        if restored is None:
            self.fail("the snapshot should be restorable")

        self.assertEqual(1, restored.checkpoint_version)

        try:
            batch = await asyncio.wait_for(anext(restored), timeout=10.0)
        finally:
            restored.close()

        self.assertEqual(1, len(batch.games))
