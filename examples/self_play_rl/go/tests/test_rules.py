# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import asyncio
import random
import unittest

import torch
from later.unittest import TestCase as AsyncTestCase
from self_play_rl.go.game import BLACK, GoGame, GoState, WHITE
from self_play_rl.mcts_py import MCTSConfig, SelfPlayEngine
from self_play_rl.networks import fp8_inference_supported
from self_play_rl.networks.inference import EagerInference, FusedBf16Inference


def _cuda_fp8_usable() -> bool:
    """Return whether an SM90+ GPU is present and can launch kernels.

    Sanitizer builds report a GPU but fail every kernel launch with
    CUDA error: invalid argument; the GPU test skips there.
    """

    if not torch.cuda.is_available() or not fp8_inference_supported(
        torch.device("cuda")
    ):
        return False

    try:
        torch.ones(1, device="cuda").add_(1).item()
    except RuntimeError:
        return False

    return True


class _UniformPredictor:
    """Packed predictor with equal point priors, a small pass prior, and zero values.

    The small pass prior keeps searched games long enough to reach captures.
    """

    def __init__(self, num_actions: int) -> None:
        self.num_actions = num_actions

    def __call__(
        self, position_cells: bytearray, to_plays: bytearray, batch_size: int
    ) -> tuple[object, object]:
        del position_cells, to_plays
        policy = torch.ones((batch_size, self.num_actions))
        policy[:, -1] = 0.01
        policy /= policy.sum(dim=1, keepdim=True)

        return policy.numpy(), torch.zeros(batch_size).numpy()


class GoRulesTest(unittest.TestCase):
    def test_rules_agree_with_native_search_on_random_games(self) -> None:
        for board_size, games in ((5, 8), (9, 2)):
            game = GoGame(board_size, komi=0.5)
            predictor = _UniformPredictor(game.num_actions)
            rng = random.Random(board_size)

            for _ in range(games):
                states = self._play_searched_game(game, predictor, rng)
                self._check_fresh_root_search(game, predictor, rng, states)

    def _play_searched_game(
        self, game: GoGame, predictor: _UniformPredictor, rng: random.Random
    ) -> list[GoState]:
        """Play persistent-tree search moves, checking each against the Python rules.

        Return every non-terminal state of the game.
        """

        state = game.initial_state()
        states = []
        tree = game.create_search_tree(
            predictor=predictor, state=state, c_puct=1.5, rng=rng
        )

        while not game.is_terminal(state) and len(states) < game.board_cells * 2:
            states.append(state)
            legal = set(game.legal_actions(state))
            result = tree.search_visits(
                mcts_visits_per_move=32, action_temperature=1.0
            ).result
            visited = {
                action for action, visits in enumerate(result.visit_counts) if visits
            }

            self.assertLessEqual(visited, legal)
            self.assertIn(result.action, legal)
            state = game.step(state, result.action)
            tree.play(result.action, reuse_subtree=True)

        return states

    def _check_fresh_root_search(
        self,
        game: GoGame,
        predictor: _UniformPredictor,
        rng: random.Random,
        states: list[GoState],
    ) -> None:
        """Search every state from a fresh root; every visit must be a legal move."""

        for state in states:
            tree = game.create_search_tree(
                predictor=predictor, state=state, c_puct=1.5, rng=rng
            )
            result = tree.search_visits(
                mcts_visits_per_move=16, leaf_parallelism=4, action_temperature=1.0
            ).result
            legal = set(game.legal_actions(state))
            visited = {
                action for action, visits in enumerate(result.visit_counts) if visits
            }

            self.assertLessEqual(visited, legal)
            self.assertIn(result.action, legal)


def _random_histories(
    count: int, board_size: int
) -> tuple[torch.Tensor, torch.Tensor, bytearray, bytearray]:
    """Return random int8 histories and players, and the same values as packed bytearrays."""

    generator = torch.Generator().manual_seed(2)
    history = torch.randint(
        -1, 2, (count, 8, board_size, board_size), dtype=torch.int8, generator=generator
    )
    to_plays = torch.where(
        torch.rand(count, generator=generator) < 0.5, BLACK, WHITE
    ).to(torch.int8)

    return (
        history,
        to_plays,
        bytearray(history.numpy().tobytes()),
        bytearray(to_plays.numpy().tobytes()),
    )


class GoPredictorTest(unittest.TestCase):
    def test_default_inference_falls_back_without_fp8_support(self) -> None:
        model = GoGame(19).build_model(hidden_size=32, residual_blocks=1)

        predictor = GoGame(19).create_predictor(model, max_batch_size=4)

        self.assertIsInstance(predictor.model, EagerInference)

    @unittest.skipUnless(_cuda_fp8_usable(), "needs an SM90+ CUDA GPU")
    def test_default_inference_uses_fp8_only_on_19x19(self) -> None:
        for board_size, uses_fp8 in ((9, False), (19, True)):
            with self.subTest(board_size=board_size):
                game = GoGame(board_size)
                model = game.build_model(hidden_size=64, residual_blocks=1).cuda()

                predictor = game.create_predictor(model, max_batch_size=4)

                self.assertEqual(
                    not isinstance(predictor.model, FusedBf16Inference), uses_fp8
                )

    @unittest.skipUnless(_cuda_fp8_usable(), "needs an SM90+ CUDA GPU")
    def test_fp8_graph_replay_matches_eager_pipeline(self) -> None:
        game = GoGame(9)
        torch.manual_seed(0)
        model = game.build_model(hidden_size=64, residual_blocks=2).cuda()
        predictor = game.create_predictor(model, max_batch_size=16, fp8_inference=True)
        history, players, cells, to_plays = _random_histories(5, 9)

        policies, values = predictor(cells, to_plays, 5)

        with torch.inference_mode():
            expected_policies, expected_values = predictor.pipeline(
                (history.cuda(), players.cuda())
            )

        torch.testing.assert_close(
            torch.from_numpy(policies), expected_policies.cpu(), atol=1e-5, rtol=0
        )
        torch.testing.assert_close(
            torch.from_numpy(values), expected_values.cpu(), atol=1e-5, rtol=0
        )


_STREAM_CONFIG = MCTSConfig(
    visits_per_move=2,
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


class GoSelfPlayEngineTest(AsyncTestCase):
    async def test_engine_recovers_its_games_from_a_snapshot(self) -> None:
        """Snapshot live games across a checkpoint swap, then restore and play them."""

        game = GoGame(5, min_pass_moves=0)
        predictor = _UniformPredictor(game.num_actions)
        engine = game.create_self_play_engine(
            predictor=predictor,
            config=_STREAM_CONFIG,
            rng=random.Random(0),
            add_root_noise=True,
            checkpoint_version=0,
        )
        drain = None
        snapshot = None

        try:
            first = await asyncio.wait_for(anext(engine), timeout=30.0)
            self.assertEqual(game.board_cells * 8, first.games[0].examples.board_len)
            engine.set_checkpoint(predictor, 1, 0)
            await asyncio.wait_for(anext(engine), timeout=30.0)
            drain = asyncio.create_task(_drain(engine))
            snapshot = await asyncio.to_thread(engine.snapshot)
        finally:
            engine.close()

            if drain is not None:
                await drain

        if snapshot is None:
            self.fail("the live games should snapshot")

        predictors = {version: predictor for version in snapshot.checkpoint_versions}
        other_komi = GoGame(5, komi=6.5).restore_self_play_engine(
            snapshot.data, predictors, _STREAM_CONFIG
        )

        if other_komi is None:
            self.fail("a snapshot written with another komi should resume")

        other_komi.close()
        restored = game.restore_self_play_engine(
            snapshot.data, predictors, _STREAM_CONFIG
        )

        if restored is None:
            self.fail("the snapshot should be restorable")

        self.assertEqual(1, restored.checkpoint_version)

        try:
            batch = await asyncio.wait_for(anext(restored), timeout=30.0)
        finally:
            restored.close()

        self.assertEqual(1, len(batch.games))

        other_board = GoGame(9).restore_self_play_engine(
            snapshot.data, predictors, _STREAM_CONFIG
        )

        if other_board is None:
            self.fail("a snapshot written on another board size should restore")

        other_board.close()
