/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Streaming chess self-play on the shared `mcts_py::SelfPlayEngine` host.

use std::collections::BTreeMap;

use pyo3::prelude::*;

use crate::encoding::encode_chess_state;
use crate::predictor::ChessPolicyValuePrediction;
use crate::predictor::call_chess_model_predictor;
use crate::state::ChessState;

#[derive(Clone)]
struct ChessSelfPlay {
    max_moves: usize,
}

impl mcts_py::SelfPlayGame for ChessSelfPlay {
    type State = ChessState;
    type Prediction = ChessPolicyValuePrediction;
    type Example = mcts_py::TrainingExample;
    type Predictor = Py<PyAny>;

    const MAX_IN_FLIGHT_PREDICTIONS: usize = 3;

    fn initial_state(&self) -> Self::State {
        ChessState::initial()
    }

    fn predict_batch(
        &self,
        predictor: &Self::Predictor,
        states: &[Self::State],
    ) -> PyResult<Vec<Self::Prediction>> {
        Python::attach(|py| call_chess_model_predictor(predictor.bind(py), states))
    }

    fn training_example(
        &self,
        state: &Self::State,
        policy: Vec<f32>,
        outcome: f32,
    ) -> Self::Example {
        (
            encode_chess_state(state).to_vec(),
            state.player(),
            policy,
            outcome,
        )
    }

    fn should_adjudicate(&self, _state: &Self::State, move_index: usize) -> bool {
        move_index >= self.max_moves
    }
}

/// Start chess self-play; see `mcts_py::SelfPlayEngine::start`.
///
/// Games still running after `max_moves` moves are adjudicated.
#[pyfunction]
pub(crate) fn start_self_play(
    max_moves: usize,
    config: mcts_py::MctsConfig,
    predictor: Py<PyAny>,
    checkpoint_version: i64,
    rng_seed: u64,
    add_root_noise: bool,
) -> PyResult<mcts_py::SelfPlayEngine> {
    Ok(mcts_py::SelfPlayEngine::start(
        ChessSelfPlay { max_moves },
        &config,
        predictor,
        checkpoint_version,
        rng_seed,
        add_root_noise,
    )?)
}

/// Resume a snapshot, or return None when it cannot resume; see `mcts_py::SelfPlayEngine::restore`.
#[pyfunction]
pub(crate) fn restore_self_play(
    max_moves: usize,
    config: mcts_py::MctsConfig,
    snapshot: &[u8],
    predictors: BTreeMap<i64, Py<PyAny>>,
) -> PyResult<Option<mcts_py::SelfPlayEngine>> {
    Ok(mcts_py::SelfPlayEngine::restore(
        ChessSelfPlay { max_moves },
        &config,
        snapshot,
        predictors,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_play_uses_the_action_cutoff_but_preserves_visit_targets() {
        let game = ChessSelfPlay { max_moves: 512 };

        assert_eq!(
            mcts_py::SelfPlayGame::action_temperature(&game, 29, 30),
            1.0,
            "chess training must sample actions before the configured cutoff",
        );

        assert_eq!(
            mcts_py::SelfPlayGame::action_temperature(&game, 30, 30),
            0.0,
            "chess training must select the highest-visit action after the cutoff",
        );
    }
}
