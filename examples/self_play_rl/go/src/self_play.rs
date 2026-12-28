/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Go self-play: the `SelfPlayGame` that plugs Go into the shared
//! `mcts_py::SelfPlayEngine` host, and the board-size-generic start and restore.

use std::collections::BTreeMap;

use pyo3::prelude::*;

use crate::encoding::GO_POSITION_HISTORY_LENGTH;
use crate::encoding::GoPrediction;
use crate::encoding::append_go_position_history;
use crate::encoding::call_go_model_predictor;
use crate::rules::GoState;
use crate::rules::go_max_turns;

#[derive(Clone)]
struct GoSelfPlay<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> {
    komi: f32,
    min_pass_moves: usize,
}

impl<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> mcts_py::SelfPlayGame
    for GoSelfPlay<BOARD_SIZE, BOARD_CELLS, ACTIONS>
{
    type State = GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>;
    type Prediction = GoPrediction<ACTIONS>;
    type Example = mcts_py::TrainingExample;
    type Predictor = Py<PyAny>;

    const MAX_IN_FLIGHT_PREDICTIONS: usize = 2;

    fn initial_state(&self) -> Self::State {
        GoState::initial(self.komi)
    }

    fn predict_batch(
        &self,
        predictor: &Self::Predictor,
        states: &[Self::State],
    ) -> PyResult<Vec<Self::Prediction>> {
        Python::attach(|py| call_go_model_predictor(predictor.bind(py), states))
    }

    fn training_example(
        &self,
        state: &Self::State,
        policy: Vec<f32>,
        outcome: f32,
    ) -> Self::Example {
        let mut board_history = Vec::with_capacity(GO_POSITION_HISTORY_LENGTH * BOARD_CELLS);

        append_go_position_history(&state.board, &state.history, &mut board_history, |cell| {
            cell
        });

        (board_history, state.to_play, policy, outcome)
    }

    /// Return point moves only before `min_pass_moves`, unless no point move is legal.
    fn root_legal_actions(&self, state: &Self::State, move_index: usize) -> Vec<usize> {
        if move_index >= self.min_pass_moves {
            return mcts_py::GameState::legal_actions(state);
        }

        let point_actions = state.legal_point_actions();

        if point_actions.is_empty() {
            mcts_py::GameState::legal_actions(state)
        } else {
            point_actions
        }
    }

    fn should_adjudicate(&self, _state: &Self::State, move_index: usize) -> bool {
        move_index >= go_max_turns(BOARD_CELLS)
    }
}

/// Start Go self-play on a `BOARD_SIZE` board; see `mcts_py::SelfPlayEngine::start`.
///
/// Before `min_pass_moves`, the root may pass only when no point move is legal.
/// Games longer than twice the board's point count are adjudicated by score.
pub(crate) fn start_engine<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    komi: f32,
    min_pass_moves: usize,
    config: &mcts_py::MctsConfig,
    predictor: Py<PyAny>,
    checkpoint_version: i64,
    rng_seed: u64,
    add_root_noise: bool,
) -> PyResult<mcts_py::SelfPlayEngine> {
    Ok(mcts_py::SelfPlayEngine::start(
        GoSelfPlay::<BOARD_SIZE, BOARD_CELLS, ACTIONS> {
            komi,
            min_pass_moves,
        },
        config,
        predictor,
        checkpoint_version,
        rng_seed,
        add_root_noise,
    )?)
}

/// Resume a Go snapshot on a `BOARD_SIZE` board, or return None when it cannot resume;
/// see `mcts_py::SelfPlayEngine::restore`.
pub(crate) fn restore_engine<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    komi: f32,
    min_pass_moves: usize,
    config: &mcts_py::MctsConfig,
    snapshot: &[u8],
    predictors: BTreeMap<i64, Py<PyAny>>,
) -> PyResult<Option<mcts_py::SelfPlayEngine>> {
    Ok(mcts_py::SelfPlayEngine::restore(
        GoSelfPlay::<BOARD_SIZE, BOARD_CELLS, ACTIONS> {
            komi,
            min_pass_moves,
        },
        config,
        snapshot,
        predictors,
    )?)
}
