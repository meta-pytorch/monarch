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
//! - `search`: `ChessSearchTree`, the persistent tree the UCI engine searches.
//! - `self_play`: `ChessSelfPlay`, the `SelfPlayGame` the shared `mcts_py` engine host plays.
//!
//! The rule functions below take a FEN history (oldest first) and parse it
//! on every call, so Python keeps no native state between calls.

mod actions;
mod encoding;
mod predictor;
mod search;
mod self_play;
mod state;

use cozy_chess::Board;
use cozy_chess::Move;
use mcts_py::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::actions::CHESS_ACTION_COUNT;
use crate::actions::action_to_move;
use crate::actions::conventional_move;
use crate::actions::cozy_move;
use crate::actions::move_to_action;
use crate::encoding::CHESS_ENCODED_LEN;
use crate::encoding::CHESS_HALFMOVE_PLANE;
use crate::encoding::CHESS_INPUT_PLANES;
use crate::encoding::CHESS_MOVE_COUNT_PLANE;
use crate::encoding::encode_chess_state;
use crate::state::parse_chess_state;

#[pyfunction]
fn chess_initial_position() -> String {
    Board::default().to_string()
}

#[pyfunction]
fn chess_current_player(position_history: Vec<String>) -> PyResult<i8> {
    Ok(parse_chess_state(&position_history)?.player())
}

#[pyfunction]
fn chess_legal_actions(position_history: Vec<String>) -> PyResult<Vec<usize>> {
    Ok(parse_chess_state(&position_history)?.legal_actions())
}

#[pyfunction]
fn chess_action_to_uci(position_history: Vec<String>, action: usize) -> PyResult<String> {
    let state = parse_chess_state(&position_history)?;

    if !state.legal_actions().contains(&action) {
        return Err(PyValueError::new_err(format!(
            "action {action} is illegal in {}",
            state.board
        )));
    }

    Ok(conventional_move(&state.board, action_to_move(&state.board, action)?).to_string())
}

#[pyfunction]
fn chess_uci_to_action(position_history: Vec<String>, uci: String) -> PyResult<usize> {
    let state = parse_chess_state(&position_history)?;

    let chess_move = uci.parse::<Move>().map_err(|error| {
        PyValueError::new_err(format!("invalid UCI chess move {uci:?}: {error}"))
    })?;

    let action = move_to_action(&state.board, cozy_move(&state.board, chess_move))
        .ok_or_else(|| PyValueError::new_err(format!("cannot encode UCI move {uci:?}")))?;

    if !state.legal_actions().contains(&action) {
        return Err(PyValueError::new_err(format!(
            "UCI move {uci:?} is illegal in {}",
            state.board
        )));
    }

    Ok(action)
}

#[pyfunction]
fn chess_terminal_value(position_history: Vec<String>) -> PyResult<Option<f32>> {
    let state = parse_chess_state(&position_history)?;

    Ok(state.is_terminal().then(|| state.terminal_value()))
}

#[pyfunction]
fn chess_step(position_history: Vec<String>, action: usize) -> PyResult<Vec<String>> {
    let state = parse_chess_state(&position_history)?;

    if state.is_terminal() {
        return Err(PyValueError::new_err(
            "cannot play from a terminal chess state",
        ));
    }

    let next = state.step(action)?;

    Ok(next.history.positions().map(Board::to_string).collect())
}

/// Return packed int8 planes (`CHESS_ENCODED_LEN` per history) and int8 side-to-move values.
#[pyfunction]
fn encode_chess_states(
    py: Python<'_>,
    position_histories: Vec<Vec<String>>,
) -> PyResult<(Py<PyBytes>, Py<PyBytes>)> {
    let mut encoded_positions = Vec::with_capacity(position_histories.len() * CHESS_ENCODED_LEN);
    let mut to_plays = Vec::with_capacity(position_histories.len());

    for history in &position_histories {
        let state = parse_chess_state(history)?;
        encoded_positions.extend(encode_chess_state(&state).map(|value| value as u8));
        to_plays.push(state.player() as u8);
    }

    Ok((
        PyBytes::new(py, &encoded_positions).unbind(),
        PyBytes::new(py, &to_plays).unbind(),
    ))
}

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
    module.add_function(wrap_pyfunction!(chess_action_to_uci, module)?)?;
    module.add_function(wrap_pyfunction!(chess_current_player, module)?)?;
    module.add_function(wrap_pyfunction!(chess_initial_position, module)?)?;
    module.add_function(wrap_pyfunction!(chess_legal_actions, module)?)?;
    module.add_function(wrap_pyfunction!(chess_step, module)?)?;
    module.add_function(wrap_pyfunction!(chess_terminal_value, module)?)?;
    module.add_function(wrap_pyfunction!(chess_uci_to_action, module)?)?;
    module.add_function(wrap_pyfunction!(encode_chess_states, module)?)?;
    module.add_function(wrap_pyfunction!(self_play::start_self_play, module)?)?;
    module.add_function(wrap_pyfunction!(self_play::restore_self_play, module)?)?;

    Ok(())
}
