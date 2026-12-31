/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The Python side of search and self-play, shared by the game extension modules.
//!
//! It holds only what needs PyO3: the self-play engine's Python class, its settings, results
//! and errors, and access to predictor output. Take everything else from `mcts` and
//! `mcts_engine` directly.
//!
//! - `engine`: the `SelfPlayEngine` Python class every game returns, which wraps
//!   `mcts_engine::SelfPlayEngine`.
//! - `error`: the engine's errors and their Python exceptions.
//! - `search`: `GameTree`, the part that every game's Python search class has in common.

use std::time::Duration;
use std::time::Instant;

use mcts::SearchLimit;
use pyo3::buffer::Element;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

mod engine;
mod error;
mod search;

pub use engine::MctsConfig;
pub use engine::SelfPlayEngine;
pub use error::Error;
pub use search::GameTree;
pub use search::Predict;

/// Borrow a predictor output buffer as a slice without copying.
///
/// Raise `ValueError`, naming the output `name`, unless the buffer is C-contiguous
/// and holds exactly `expected_values` items.
///
/// # Safety
///
/// Python buffers are often writable, so nothing stops the exporter from changing
/// the memory behind the slice. The caller must keep the buffer unchanged while the
/// slice is alive: hold the GIL and run no Python code until the slice is dropped.
pub unsafe fn buffer_as_slice<'a, T: Element>(
    buffer: &'a PyBuffer<T>,
    expected_values: usize,
    name: &str,
) -> PyResult<&'a [T]> {
    if buffer.item_count() != expected_values {
        return Err(PyValueError::new_err(format!(
            "predictor returned {} {name} values, expected {}",
            buffer.item_count(),
            expected_values,
        )));
    }

    if !buffer.is_c_contiguous() {
        return Err(PyValueError::new_err(format!(
            "predictor returned non-contiguous {name} buffer",
        )));
    }

    // SAFETY: `buffer` is a typed `PyBuffer<T>`, so extraction validated the
    // element format, item size, and pointer alignment. The item count and
    // C-contiguity checks above ensure the memory covers exactly
    // `expected_values` adjacent `T` values. The returned slice lifetime is
    // tied to `buffer`, which keeps the Python exporter alive, and the caller
    // keeps the memory unchanged while the slice is alive.
    Ok(unsafe { std::slice::from_raw_parts(buffer.buf_ptr() as *const T, expected_values) })
}

/// Return a deadline `move_time_ms` from now; reject zero or overflowing budgets.
pub fn move_time_limit(move_time_ms: u64) -> PyResult<SearchLimit> {
    if move_time_ms == 0 {
        return Err(PyValueError::new_err("move_time_ms must be positive"));
    }

    Instant::now()
        .checked_add(Duration::from_millis(move_time_ms))
        .map(SearchLimit::Deadline)
        .ok_or_else(|| PyValueError::new_err("move_time_ms is too large"))
}

/// What one search chose, and how much it searched.
#[pyclass(frozen, get_all)]
pub struct SearchOutcome {
    /// The chosen move, which is not played yet.
    action: usize,
    /// How good the position looks to the player to move, from -1 to 1.
    root_value: f32,
    /// Visits in this search. Visits kept from earlier searches do not count.
    visits_completed: usize,
    /// How long the search took, in seconds.
    elapsed_s: f64,
}

impl From<mcts::SearchOutcome> for SearchOutcome {
    fn from(search: mcts::SearchOutcome) -> Self {
        Self {
            action: search.summary.action,
            root_value: search.summary.root_value,
            visits_completed: search.visits_completed,
            elapsed_s: search.elapsed.as_secs_f64(),
        }
    }
}

/// One position's board cells, side to move, policy target, and outcome, as games emit it.
pub type TrainingExample = (Vec<i8>, i8, Vec<f32>, f32);
