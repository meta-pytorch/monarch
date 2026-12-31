/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Python classes and functions of `self_play_rl.go._native`.
//!
//! Board size is a const generic in the native code. The functions here turn the board size
//! that Python passes into the right one.
//! Python never handles a Go position: self-play and `GoSearchTree` keep their
//! games here and take and return actions.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use mcts::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::rules::BLACK;
use crate::search::GoTree;
use crate::search::with_tree;
use crate::self_play::restore_engine;
use crate::self_play::start_engine;

const GO_SUPPORTED_BOARD_SIZES: &str = "5, 9, 13, 19";

/// Return the `ValueError` for a board size that is not 5, 9, 13, or 19.
pub(crate) fn unsupported_go_board_size(board_size: usize) -> PyErr {
    PyValueError::new_err(format!(
        "unsupported board_size {board_size}; supported board sizes: {GO_SUPPORTED_BOARD_SIZES}",
    ))
}

/// Call generic `$function::<SIZE, CELLS, ACTIONS>` for a runtime board size.
macro_rules! dispatch_go_board_function {
    ($board_size:expr, $function:ident $(, $argument:expr)* $(,)?) => {
        match $board_size {
            5 => $function::<5, 25, 26>($($argument),*),
            9 => $function::<9, 81, 82>($($argument),*),
            13 => $function::<13, 169, 170>($($argument),*),
            19 => $function::<19, 361, 362>($($argument),*),
            unsupported => Err(unsupported_go_board_size(unsupported)),
        }
    };
}

#[pyfunction]
#[expect(
    clippy::too_many_arguments,
    reason = "the Go rules, the MCTSConfig, and the first checkpoint, as Python passes them"
)]
/// Start playing Go games in native threads and return the engine that yields them.
///
/// - `board_size` is 5, 9, 13, or 19. `komi` is white's bonus in the final score.
/// - `min_pass_moves` forbids passing for that many turns, unless nothing else is
///   legal. It applies to the moves played, not to moves the search only considers.
/// - `predictor` plays under the name `checkpoint_version`.
/// - `add_root_noise` adds the exploration noise that training games need.
///
/// A game that reaches twice as many turns as the board has points is stopped and
/// scored as it stands. Invalid settings raise `ValueError`.
fn start_self_play(
    board_size: usize,
    komi: f32,
    min_pass_moves: usize,
    config: mcts_py::MctsConfig,
    predictor: Py<PyAny>,
    checkpoint_version: i64,
    rng_seed: u64,
    add_root_noise: bool,
) -> PyResult<mcts_py::SelfPlayEngine> {
    dispatch_go_board_function!(
        board_size,
        start_engine,
        komi,
        min_pass_moves,
        &config,
        predictor,
        checkpoint_version,
        rng_seed,
        add_root_noise
    )
}

/// Continue the games saved in `snapshot`, or return None if it cannot be used here.
///
/// `predictors` maps checkpoint versions to predictors. Games that need a version
/// without a predictor are dropped. The other arguments are the same as for
/// `start_self_play`; root noise is always on.
#[pyfunction]
fn restore_self_play(
    board_size: usize,
    komi: f32,
    min_pass_moves: usize,
    config: mcts_py::MctsConfig,
    snapshot: &[u8],
    predictors: BTreeMap<i64, Py<PyAny>>,
) -> PyResult<Option<mcts_py::SelfPlayEngine>> {
    dispatch_go_board_function!(
        board_size,
        restore_engine,
        komi,
        min_pass_moves,
        &config,
        snapshot,
        predictors
    )
}

/// One Go game that can be searched and played, starting from an empty board.
///
/// `board_size` is 5, 9, 13, or 19, and `moves` are played first. Actions number the
/// points row by row from 0, and the last one is a pass: on a 5x5 board, 12 is the
/// centre and 25 is a pass.
///
/// `predictor(boards, to_plays, batch_size)` returns move probabilities and values.
/// Searching keeps its work: another search adds to it, and playing a move keeps the
/// part below that move. Do not change the network while using the tree, because old
/// and new results would mix.
///
/// Illegal moves, and searching or playing when the game is over, raise `ValueError`
/// and leave the game unchanged.
///
/// ```python
/// >>> from array import array
/// >>> def know_nothing(boards, to_plays, batch_size):
/// ...     policies = array("f", bytes(4 * 26 * batch_size))
/// ...     return policies, array("f", bytes(4 * batch_size))
/// >>> tree = GoSearchTree(5, 0.5, [12], know_nothing, c_puct=1.5, rng_seed=0)
/// >>> tree.black_to_move, tree.black_score_margin  # black owns all 25 points
/// (False, 24.5)
/// >>> result = tree.search_visits(64, leaf_parallelism=8, action_temperature=0.0)
/// >>> result.visits_completed
/// 64
/// >>> for _ in range(2):
/// ...     _ = tree.play(25, reuse_subtree=True)
/// >>> tree.is_terminal  # both players passed
/// True
/// ```
#[pyclass]
struct GoSearchTree(GoTree);

#[pymethods]
impl GoSearchTree {
    /// Start from an empty board and play `moves`, which are action numbers.
    ///
    /// `c_puct` sets how much the search explores. `rng_seed` only affects moves chosen
    /// at a positive temperature. An unsupported board size, an illegal move, or an
    /// invalid `c_puct` raises `ValueError`.
    #[new]
    fn new(
        board_size: usize,
        komi: f32,
        moves: Vec<usize>,
        predictor: Py<PyAny>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        GoTree::new(board_size, komi, &moves, predictor, c_puct, rng_seed).map(Self)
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
        let limit = mcts_py::move_time_limit(move_time_ms)?;

        with_tree!(&mut self.0, game => {
            game.search(py, limit, leaf_parallelism, action_temperature)
        })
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
        let limit = mcts::SearchLimit::Visits(mcts_visits_per_move);

        with_tree!(&mut self.0, game => {
            game.search(py, limit, leaf_parallelism, action_temperature)
        })
    }

    /// Play an action number. Return True if the search below that move was kept.
    ///
    /// With `reuse_subtree` False, or if the position was never searched, the next
    /// search starts from nothing.
    #[pyo3(signature = (action, *, reuse_subtree=true))]
    fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        with_tree!(&mut self.0, game => game.play(action, reuse_subtree))
    }

    /// Whether the game is over, which means both players passed in a row.
    #[getter]
    fn is_terminal(&self) -> bool {
        with_tree!(&self.0, game => game.state().is_terminal())
    }

    /// Whether black is to move.
    #[getter]
    fn black_to_move(&self) -> bool {
        with_tree!(&self.0, game => game.state().to_play == BLACK)
    }

    /// How many points black is ahead by if the game ended now, after komi.
    ///
    /// Every stone on the board counts as alive.
    #[getter]
    fn black_score_margin(&self) -> f32 {
        with_tree!(&self.0, game => game.state().black_score_margin())
    }

    /// Visits to the current position so far, including any kept from before the last move.
    #[getter]
    fn root_visit_count(&self) -> u32 {
        with_tree!(&self.0, game => game.root_visit_count())
    }
}

/// Register the classes and functions of `self_play_rl.go._native`.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<GoSearchTree>()?;
    module.add_class::<mcts_py::SearchOutcome>()?;
    module.add_class::<mcts_py::SelfPlayEngine>()?;
    module.add_function(wrap_pyfunction!(start_self_play, module)?)?;
    module.add_function(wrap_pyfunction!(restore_self_play, module)?)?;

    Ok(())
}
