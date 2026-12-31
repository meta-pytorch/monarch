/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! `GameTree`: one game that Python searches and plays move by move.

use std::num::NonZeroUsize;

use mcts::GameState;
use mcts::ModelPrediction;
use mcts::Puct;
use mcts::SearchLimit;
use mcts::SearchSettings;
use mcts::SearchTree;
use mcts::StdRng;
use pyo3::prelude::*;

use crate::SearchOutcome;
use crate::engine::ensure_callable;
use crate::error::Error;

/// Asks a Python predictor about positions, and returns one answer for each, in order.
pub type Predict<State, Prediction> = fn(&Bound<'_, PyAny>, &[State]) -> PyResult<Vec<Prediction>>;

/// One game, its search tree, and the Python predictor that guides the search.
///
/// This is everything that the search classes of the games have in common. Each game wraps
/// it in its own Python class, because a Python class cannot be generic.
///
/// Searching keeps its work: another search adds to it, and playing a move keeps the part
/// below that move. Do not change the network while using the tree, because old and new
/// results would mix.
///
/// ```ignore
/// let mut game = GameTree::new(
///     ChessState::initial(),
///     predictor,
///     call_chess_model_predictor,
///     1.5, // c_puct
///     0,   // rng_seed
/// )?;
/// let result = game.search(py, SearchLimit::Visits(visits), leaves, 0.0)?;
/// ```
pub struct GameTree<State, Prediction> {
    tree: SearchTree<State>,
    predictor: Py<PyAny>,
    predict: Predict<State, Prediction>,
    puct: Puct,
    rng: StdRng,
}

impl<State, Prediction> GameTree<State, Prediction>
where
    State: GameState<Error = PyErr>,
    Prediction: ModelPrediction,
{
    /// Start at `state`, with nothing searched yet.
    ///
    /// `c_puct` sets how much the search explores. `rng_seed` only affects moves chosen at a
    /// positive temperature. An invalid `c_puct`, or a predictor that cannot be called,
    /// raises `ValueError`.
    pub fn new(
        state: State,
        predictor: Py<PyAny>,
        predict: Predict<State, Prediction>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        ensure_callable(&predictor)?;

        let root_legal_actions = state.legal_actions();

        Ok(Self {
            tree: SearchTree::new(state, root_legal_actions),
            predictor,
            predict,
            puct: Puct::try_new(c_puct).map_err(|error| Error::InvalidArgument(error.0))?,
            rng: mcts::seeded_rng(rng_seed),
        })
    }

    /// Search until `limit` and choose a move, without playing it.
    ///
    /// `leaf_parallelism` is the largest batch sent to the predictor. At an
    /// `action_temperature` of 0 the most visited move is chosen. A finished game raises
    /// `ValueError`.
    pub fn search(
        &mut self,
        py: Python<'_>,
        limit: SearchLimit,
        leaf_parallelism: NonZeroUsize,
        action_temperature: f32,
    ) -> PyResult<SearchOutcome> {
        let settings = SearchSettings {
            puct: self.puct,
            limit,
            leaf_parallelism,
            action_temperature,
        };

        let predictor = self.predictor.bind(py);
        let predict = self.predict;

        self.tree
            .search(settings, &mut self.rng, |states| predict(predictor, states))
            .map(Into::into)
    }

    /// Play a move. Return true if the search below it was kept.
    ///
    /// An illegal move raises `ValueError` and leaves the game unchanged.
    pub fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        self.tree.play(action, reuse_subtree)
    }

    /// The current position.
    pub fn state(&self) -> &State {
        self.tree.state()
    }

    /// Visits to the current position, including any kept from before the last move.
    pub fn root_visit_count(&self) -> u32 {
        self.tree.root().visit_count
    }
}
