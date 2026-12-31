/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Native MCTS over one Go game for one board size: a persistent tree searched
//! with a packed Python predictor.

use mcts_py::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::encoding::call_go_model_predictor;
use crate::rules::BLACK;
use crate::rules::GoState;

/// One board size's persistent search tree with its PUCT rule and random source.
pub(crate) struct SizedGoSearchTree<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
> {
    tree: mcts_py::SearchTree<GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>>,
    puct: mcts_py::Puct,
    rng: mcts_py::StdRng,
}

impl<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize>
    SizedGoSearchTree<BOARD_SIZE, BOARD_CELLS, ACTIONS>
{
    /// Start from an empty board and play `moves`.
    pub(crate) fn new(komi: f32, moves: &[usize], c_puct: f32, rng_seed: u64) -> PyResult<Self> {
        let mut state = GoState::initial(komi);

        for &action in moves {
            state.step_in_place(action)?;
        }

        let root_legal_actions = state.legal_actions();

        Ok(Self {
            tree: mcts_py::SearchTree::new(state, root_legal_actions),
            puct: mcts_py::Puct::try_new(c_puct).map_err(|error| PyValueError::new_err(error.0))?,
            rng: mcts_py::seeded_rng(rng_seed),
        })
    }

    pub(crate) fn search(
        &mut self,
        predictor: &Bound<'_, PyAny>,
        limit: mcts_py::SearchLimit,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        let settings = mcts_py::SearchSettings {
            puct: self.puct,
            limit,
            leaf_parallelism: mcts_py::positive("leaf_parallelism", leaf_parallelism)?,
            action_temperature,
        };

        self.tree
            .search(settings, &mut self.rng, |states| {
                call_go_model_predictor(predictor, states)
            })
            .map(Into::into)
    }

    pub(crate) fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        self.tree.play(action, reuse_subtree)
    }

    pub(crate) fn is_terminal(&self) -> bool {
        self.tree.state().is_terminal()
    }

    pub(crate) fn black_to_move(&self) -> bool {
        self.tree.state().to_play == BLACK
    }

    pub(crate) fn black_score_margin(&self) -> f32 {
        self.tree.state().black_score_margin()
    }

    pub(crate) fn root_visit_count(&self) -> u32 {
        self.tree.root().visit_count
    }
}
