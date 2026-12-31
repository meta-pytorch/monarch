/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Go rules, native search, and self-play engines exposed as the
//! `self_play_rl.go._native` Python extension module.
//!
//! - `rules`: board state, captures, suicide, positional superko, and scoring.
//! - `encoding`: model input history and the packed Python predictor call.
//! - `search`: the persistent search tree the GTP engine searches, per board size.
//! - `self_play`: `GoSelfPlay`, the `SelfPlayGame` the shared `mcts_py` engine host plays.
//! - `python`: the Python classes and functions.

use pyo3::prelude::*;

mod encoding;
mod python;
mod rules;
mod search;
mod self_play;

/// Register the Go engine's Python API on `self_play_rl.go._native`.
#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    python::register(module)
}
