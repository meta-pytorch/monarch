/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Interactive chess search over a FEN history: one persistent search tree.

use mcts_py::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::predictor::call_chess_model_predictor;
use crate::state::ChessState;
use crate::state::parse_chess_state;

/// A persistent chess search tree over a FEN history, with its predictor, PUCT rule, and random source.
#[pyclass(module = "self_play_rl.chess._native")]
pub(crate) struct ChessSearchTree {
    predictor: Py<PyAny>,
    tree: mcts_py::SearchTree<ChessState>,
    puct: mcts_py::Puct,
    rng: mcts_py::StdRng,
}

impl ChessSearchTree {
    fn run_search(
        &mut self,
        py: Python<'_>,
        limit: mcts_py::SearchLimit,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        let predictor = self.predictor.bind(py);

        let settings = mcts_py::SearchSettings {
            puct: self.puct,
            limit,
            leaf_parallelism: mcts_py::positive("leaf_parallelism", leaf_parallelism)?,
            action_temperature,
        };

        self.tree
            .search(settings, &mut self.rng, |states| {
                call_chess_model_predictor(predictor, states)
            })
            .map(Into::into)
    }
}

#[pymethods]
impl ChessSearchTree {
    #[new]
    fn new(
        position_history: Vec<String>,
        predictor: Py<PyAny>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        let state = parse_chess_state(&position_history)?;
        let root_legal_actions = state.legal_actions();

        Ok(Self {
            predictor,
            tree: mcts_py::SearchTree::new(state, root_legal_actions),
            puct: mcts_py::Puct::try_new(c_puct).map_err(|error| PyValueError::new_err(error.0))?,
            rng: mcts_py::seeded_rng(rng_seed),
        })
    }

    fn search(
        &mut self,
        py: Python<'_>,
        move_time_ms: u64,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.run_search(
            py,
            mcts_py::move_time_limit(move_time_ms)?,
            leaf_parallelism,
            action_temperature,
        )
    }

    fn search_visits(
        &mut self,
        py: Python<'_>,
        mcts_visits_per_move: usize,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.run_search(
            py,
            mcts_py::SearchLimit::Visits(mcts_py::positive(
                "mcts_visits_per_move",
                mcts_visits_per_move,
            )?),
            leaf_parallelism,
            action_temperature,
        )
    }

    fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        self.tree.play(action, reuse_subtree)
    }

    #[getter]
    fn root_visit_count(&self) -> u32 {
        self.tree.root().visit_count
    }
}
