/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Interactive chess search: one game and its persistent search tree.

use std::num::NonZeroUsize;

use cozy_chess::Color;
use mcts::GameState;
use mcts_py::GameTree;
use pyo3::prelude::*;

use crate::predictor::ChessPolicyValuePrediction;
use crate::predictor::call_chess_model_predictor;
use crate::state::ChessState;

/// One chess game that can be searched and played, starting from `fen` and `moves`.
///
/// `predictor(positions, legal_logit_indices, batch_size)` returns the network's
/// logits and values. Searching keeps its work: another search adds to it, and
/// playing a move keeps the part below that move. Do not change the network while
/// using the tree, because old and new results would mix.
///
/// Moves are UCI text or action numbers. Illegal moves, and searching or playing
/// when the game is over, raise `ValueError` and leave the game unchanged.
///
/// Here black can give checkmate, and the search finds it with a predictor that
/// knows nothing:
///
/// ```python
/// >>> from array import array
/// >>> def know_nothing(positions, legal_logit_indices, batch_size):
/// ...     logits = array("f", bytes(len(legal_logit_indices)))
/// ...     return logits, array("f", bytes(4 * batch_size))
/// >>> tree = ChessSearchTree(
/// ...     None, ["f2f3", "e7e5", "g2g4"], know_nothing, c_puct=1.5, rng_seed=0
/// ... )
/// >>> tree.white_to_move
/// False
/// >>> result = tree.search_visits(400, leaf_parallelism=1, action_temperature=0.0)
/// >>> tree.action_to_uci(result.action)
/// 'd8h4'
/// >>> tree.play_uci("d8h4")
/// True
/// >>> tree.is_terminal
/// True
/// ```
#[pyclass(module = "self_play_rl.chess._native")]
pub(crate) struct ChessSearchTree(GameTree<ChessState, ChessPolicyValuePrediction>);

#[pymethods]
impl ChessSearchTree {
    /// Start from `fen`, or the standard position if it is None, and play UCI `moves`.
    ///
    /// `c_puct` sets how much the search explores. `rng_seed` only affects moves chosen
    /// at a positive temperature. An invalid FEN, move, or `c_puct` raises `ValueError`.
    #[new]
    fn new(
        fen: Option<&str>,
        moves: Vec<String>,
        predictor: Py<PyAny>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        let mut state = fen.map_or_else(|| Ok(ChessState::initial()), ChessState::from_fen)?;

        for uci in &moves {
            state = state.step(state.uci_to_action(uci)?)?;
        }

        GameTree::new(
            state,
            predictor,
            call_chess_model_predictor,
            c_puct,
            rng_seed,
        )
        .map(Self)
    }

    /// Search for about `move_time_ms` milliseconds and choose a move, without playing it.
    ///
    /// It can run over, because a batch that has started is finished, and at least one
    /// batch always runs.
    ///
    /// `leaf_parallelism` is the largest batch sent to the predictor, 1 by default. At an
    /// `action_temperature` of 0 the most visited move is chosen. At 1, moves are chosen
    /// at random in proportion to their visits.
    #[pyo3(signature = (move_time_ms, *, action_temperature, leaf_parallelism=NonZeroUsize::MIN))]
    fn search(
        &mut self,
        py: Python<'_>,
        move_time_ms: u64,
        action_temperature: f32,
        leaf_parallelism: NonZeroUsize,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.0.search(
            py,
            mcts_py::move_time_limit(move_time_ms)?,
            leaf_parallelism,
            action_temperature,
        )
    }

    /// Search for `mcts_visits_per_move` more visits and choose a move, without playing it.
    ///
    /// Visits kept from earlier searches do not count towards this number. The other
    /// arguments are the same as for `search`.
    #[pyo3(signature = (mcts_visits_per_move, *, action_temperature, leaf_parallelism=NonZeroUsize::MIN))]
    fn search_visits(
        &mut self,
        py: Python<'_>,
        mcts_visits_per_move: NonZeroUsize,
        action_temperature: f32,
        leaf_parallelism: NonZeroUsize,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.0.search(
            py,
            mcts::SearchLimit::Visits(mcts_visits_per_move),
            leaf_parallelism,
            action_temperature,
        )
    }

    /// Play an action number. Return True if the search below that move was kept.
    ///
    /// With `reuse_subtree` False, or if the position was never searched, the next
    /// search starts from nothing.
    #[pyo3(signature = (action, *, reuse_subtree=true))]
    fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        self.0.play(action, reuse_subtree)
    }

    /// Play a UCI move, keeping the search below it. Return True if there was any to keep.
    fn play_uci(&mut self, uci: &str) -> PyResult<bool> {
        let action = self.0.state().uci_to_action(uci)?;

        self.0.play(action, true)
    }

    /// Return a legal action number as a UCI move, for example `e2e4`.
    fn action_to_uci(&self, action: usize) -> PyResult<String> {
        self.0.state().action_to_uci(action)
    }

    /// Whether the game is over. Insufficient material alone does not end it.
    #[getter]
    fn is_terminal(&self) -> bool {
        self.0.state().is_terminal()
    }

    /// Whether white is to move.
    #[getter]
    fn white_to_move(&self) -> bool {
        self.0.state().board.side_to_move() == Color::White
    }

    /// Visits to the current position so far, including any kept from before the last move.
    #[getter]
    fn root_visit_count(&self) -> u32 {
        self.0.root_visit_count()
    }
}
