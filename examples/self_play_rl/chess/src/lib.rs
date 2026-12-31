/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Chess rules, native search, and self-play engines exposed as the
//! `self_play_rl.chess._native` Python extension module.
//!
//! - `actions`: the 8x8x73 move encoding.
//! - `state`: positions with repetition history, as the MCTS game state.
//! - `encoding`: network input planes.
//! - `predictor`: calls into the Python packed predictor.
//! - `search`: `ChessSearchTree`, one game and its search tree, which the UCI engine plays.
//! - `self_play`: `ChessSelfPlay`, the `SelfPlayGame` the shared `mcts_py` engine host plays.
//!
//! Python never handles a chess position: self-play and `ChessSearchTree` keep
//! their games here and take and return actions, UCI moves, and encoded planes.

mod actions;
mod encoding;
mod predictor;
mod search;
mod self_play;
mod state;

use pyo3::prelude::*;

use crate::actions::CHESS_ACTION_COUNT;
use crate::encoding::CHESS_HALFMOVE_PLANE;
use crate::encoding::CHESS_INPUT_PLANES;
use crate::encoding::CHESS_MOVE_COUNT_PLANE;

/// Register the chess engine's Python API on `self_play_rl.chess._native`.
#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("CHESS_ACTION_COUNT", CHESS_ACTION_COUNT)?;
    module.add("CHESS_INPUT_PLANES", CHESS_INPUT_PLANES)?;
    module.add("CHESS_MOVE_COUNT_PLANE", CHESS_MOVE_COUNT_PLANE)?;
    module.add("CHESS_HALFMOVE_PLANE", CHESS_HALFMOVE_PLANE)?;
    module.add_class::<mcts_py::SearchOutcome>()?;
    module.add_class::<mcts_py::SelfPlayEngine>()?;
    module.add_class::<search::ChessSearchTree>()?;
    module.add_function(wrap_pyfunction!(encoding::encode_random_positions, module)?)?;
    module.add_function(wrap_pyfunction!(self_play::start_self_play, module)?)?;
    module.add_function(wrap_pyfunction!(self_play::restore_self_play, module)?)?;

    Ok(())
}
