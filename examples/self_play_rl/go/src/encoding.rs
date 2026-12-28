/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Model input encoding and the packed Python predictor call.
//!
//! A position is encoded as its eight newest boards, newest first, padded
//! with empty boards. The Python predictor (`GoPredictor` in `game.py`)
//! receives those int8 cells and int8 side-to-move values as bytearrays and
//! returns float32 policy and value buffers.

use mcts_py::GameState;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyByteArray;

use crate::rules::EMPTY;
use crate::rules::GoHistory;
use crate::rules::GoState;

pub(crate) const GO_POSITION_HISTORY_LENGTH: usize = 8;

pub(crate) type GoPrediction<const ACTIONS: usize> = mcts_py::PolicyValuePrediction<ACTIONS>;

fn append_encoded_go_position<const BOARD_CELLS: usize, T>(
    position: &[i8; BOARD_CELLS],
    output: &mut Vec<T>,
    encode: &mut impl FnMut(i8) -> T,
) {
    for cell in position {
        output.push(encode(*cell));
    }
}

/// Append `board` and up to seven earlier history positions, newest first, then pad.
///
/// The newest history entry is skipped when it equals `board`, so a history
/// that already ends with the current board does not repeat it. Always
/// appends exactly `GO_POSITION_HISTORY_LENGTH * BOARD_CELLS` encoded cells.
pub(crate) fn append_go_position_history<const BOARD_CELLS: usize, T: Copy>(
    board: &[i8; BOARD_CELLS],
    history: &GoHistory<BOARD_CELLS>,
    output: &mut Vec<T>,
    mut encode: impl FnMut(i8) -> T,
) {
    let output_start = output.len();
    let mut positions_written = 1;
    append_encoded_go_position(board, output, &mut encode);
    let mut history_positions = history.positions().rev();

    if let Some(position) = history_positions.next()
        && position != board
    {
        append_encoded_go_position(position, output, &mut encode);
        positions_written += 1;
    }

    for position in history_positions {
        if positions_written == GO_POSITION_HISTORY_LENGTH {
            break;
        }

        append_encoded_go_position(position, output, &mut encode);
        positions_written += 1;
    }

    output.resize(
        output_start + GO_POSITION_HISTORY_LENGTH * BOARD_CELLS,
        encode(EMPTY),
    );
}

fn encode_go_model_inputs<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    states: &[GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>],
) -> PyResult<(Vec<u8>, Vec<u8>)> {
    let mut position_histories =
        Vec::with_capacity(states.len() * GO_POSITION_HISTORY_LENGTH * BOARD_CELLS);

    let mut to_plays = Vec::with_capacity(states.len());

    for (state_index, state) in states.iter().enumerate() {
        if state.is_terminal() {
            return Err(PyValueError::new_err(format!(
                "go predictor received terminal state {state_index}",
            )));
        }

        append_go_position_history(
            &state.board,
            &state.history,
            &mut position_histories,
            |cell| cell as u8,
        );

        to_plays.push(state.to_play as u8);
    }

    Ok((position_histories, to_plays))
}

/// Predict non-terminal states with a packed Python predictor, in input order.
#[tracing::instrument(skip_all, fields(batch_size = states.len()))]
pub(crate) fn call_go_model_predictor<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    predictor: &Bound<'_, PyAny>,
    states: &[GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>],
) -> PyResult<Vec<GoPrediction<ACTIONS>>> {
    if states.is_empty() {
        return Ok(Vec::new());
    }

    let (position_histories, to_plays) = encode_go_model_inputs(states)?;

    let result = predictor.call1((
        PyByteArray::new(predictor.py(), &position_histories),
        PyByteArray::new(predictor.py(), &to_plays),
        states.len(),
    ))?;

    let values_buffer: PyBuffer<f32> = result.get_item(1)?.extract()?;
    let policies_buffer: PyBuffer<f32> = result.get_item(0)?.extract()?;

    // SAFETY: the GIL is held and no Python code runs until both slices are
    // dropped at the end of this function, so the predictor cannot change the
    // buffers while they are borrowed.
    let (values, policies) = unsafe {
        (
            mcts_py::buffer_as_slice(&values_buffer, states.len(), "value")?,
            mcts_py::buffer_as_slice(&policies_buffer, states.len() * ACTIONS, "policy")?,
        )
    };

    Ok(policies
        .as_chunks::<ACTIONS>()
        .0
        .iter()
        .zip(values)
        .map(|(&policy, &value)| GoPrediction { policy, value })
        .collect())
}
