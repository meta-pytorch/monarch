/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! PyO3 support shared by the game extension modules: search re-exports,
//! buffer and policy parsing, and the self-play engine's Python class.
//!
//! - `engine`: the `SelfPlayEngine` Python class every game returns, which wraps
//!   `mcts_engine::SelfPlayEngine`.
//! - `error`: the engine's errors and their Python exceptions.

use std::num::NonZeroUsize;
use std::time::Duration;
use std::time::Instant;

pub use mcts::*;
pub use mcts_engine::*;
use pyo3::buffer::Element;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

mod engine;
mod error;

pub use engine::MctsConfig;
pub use engine::SelfPlayEngine;
pub use error::Error;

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

/// Return `value` as a `NonZeroUsize`, or an error naming `name`, raised as `ValueError`, when it is zero.
pub fn positive(name: &str, value: usize) -> Result<NonZeroUsize, Error> {
    NonZeroUsize::new(value)
        .ok_or_else(|| Error::InvalidArgument(format!("{name} must be positive")))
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

/// One root search with its measured wall time and predictor work.
#[pyclass(frozen, get_all)]
pub struct SearchOutcome {
    action: usize,
    policy_target: Vec<f32>,
    visit_counts: Vec<u32>,
    root_value: f32,
    visits_completed: usize,
    elapsed_s: f64,
    inference_batches: usize,
    inference_items: usize,
    max_inference_batch_size: usize,
}

impl From<mcts::SearchOutcome> for SearchOutcome {
    fn from(search: mcts::SearchOutcome) -> Self {
        Self {
            action: search.summary.action,
            policy_target: search.summary.policy_target,
            visit_counts: search.summary.visit_counts,
            root_value: search.summary.root_value,
            visits_completed: search.visits_completed,
            elapsed_s: search.elapsed.as_secs_f64(),
            inference_batches: search.inference_batches,
            inference_items: search.inference_items,
            max_inference_batch_size: search.max_inference_batch_size,
        }
    }
}

/// One position's board cells, side to move, policy target, and outcome, as games emit it.
pub type TrainingExample = (Vec<i8>, i8, Vec<f32>, f32);
