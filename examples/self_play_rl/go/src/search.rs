/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A Go game and its search tree, for any supported board size.

use mcts::GameState;
use mcts_py::GameTree;
use pyo3::prelude::*;

use crate::encoding::GoPrediction;
use crate::encoding::call_go_model_predictor;
use crate::python::unsupported_go_board_size;
use crate::rules::GoState;

type SizedTree<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> =
    GameTree<GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>, GoPrediction<ACTIONS>>;

/// One game on a board of 5, 9, 13, or 19. Use `with_tree!` to work with it.
pub(crate) enum GoTree {
    Board5(SizedTree<5, 25, 26>),
    Board9(SizedTree<9, 81, 82>),
    Board13(SizedTree<13, 169, 170>),
    Board19(SizedTree<19, 361, 362>),
}

/// Evaluate an expression with the `GameTree` inside a `GoTree`, whatever its board size.
///
/// ```ignore
/// let visits = with_tree!(&tree, game => game.root_visit_count());
/// ```
macro_rules! with_tree {
    ($tree:expr, $game:ident => $value:expr) => {
        match $tree {
            $crate::search::GoTree::Board5($game) => $value,
            $crate::search::GoTree::Board9($game) => $value,
            $crate::search::GoTree::Board13($game) => $value,
            $crate::search::GoTree::Board19($game) => $value,
        }
    };
}

pub(crate) use with_tree;

impl GoTree {
    /// Start from an empty board and play `moves`.
    ///
    /// An unsupported board size or an illegal move raises `ValueError`.
    pub(crate) fn new(
        board_size: usize,
        komi: f32,
        moves: &[usize],
        predictor: Py<PyAny>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        Ok(match board_size {
            5 => Self::Board5(sized_tree(komi, moves, predictor, c_puct, rng_seed)?),
            9 => Self::Board9(sized_tree(komi, moves, predictor, c_puct, rng_seed)?),
            13 => Self::Board13(sized_tree(komi, moves, predictor, c_puct, rng_seed)?),
            19 => Self::Board19(sized_tree(komi, moves, predictor, c_puct, rng_seed)?),
            unsupported => return Err(unsupported_go_board_size(unsupported)),
        })
    }
}

/// Start from an empty `BOARD_SIZE` board and play `moves`.
fn sized_tree<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize>(
    komi: f32,
    moves: &[usize],
    predictor: Py<PyAny>,
    c_puct: f32,
    rng_seed: u64,
) -> PyResult<SizedTree<BOARD_SIZE, BOARD_CELLS, ACTIONS>> {
    let mut state = GoState::initial(komi);

    for &action in moves {
        state.step_in_place(action)?;
    }

    GameTree::new(state, predictor, call_go_model_predictor, c_puct, rng_seed)
}
