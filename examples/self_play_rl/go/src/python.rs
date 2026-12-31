/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Python classes and functions of `self_play_rl.go._native`.
//!
//! Board size is a const generic in the native code, so each class wraps an
//! enum with one variant per supported board size and dispatches to it.
//! Python never handles a Go position: self-play and `GoSearchTree` keep their
//! games here and take and return actions.

use std::collections::BTreeMap;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::search::SizedGoSearchTree;
use crate::self_play::restore_engine;
use crate::self_play::start_engine;

const GO_SUPPORTED_BOARD_SIZES: &str = "5, 9, 13, 19";

fn unsupported_go_board_size(board_size: usize) -> PyErr {
    PyValueError::new_err(format!(
        "unsupported board_size {board_size}; supported board sizes: {GO_SUPPORTED_BOARD_SIZES}",
    ))
}

/// Define enum `$name` with one `$implementation<SIZE, CELLS, ACTIONS>` variant per board size.
macro_rules! define_go_board_inner {
    ($name:ident, $implementation:ident) => {
        enum $name {
            Board5($implementation<5, 25, 26>),
            Board9($implementation<9, 81, 82>),
            Board13($implementation<13, 169, 170>),
            Board19($implementation<19, 361, 362>),
        }
    };
}

/// Build the `$inner` variant for `$board_size` with `$implementation::$constructor`.
///
/// Returns from the enclosing function on a constructor error or an
/// unsupported board size.
macro_rules! construct_go_board_inner {
    (
        $inner:ident,
        $board_size:expr,
        $implementation:ident :: $constructor:ident ($($argument:expr),* $(,)?)
    ) => {
        match $board_size {
            5 => $inner::Board5($implementation::<5, 25, 26>::$constructor($($argument),*)?),
            9 => $inner::Board9($implementation::<9, 81, 82>::$constructor($($argument),*)?),
            13 => $inner::Board13($implementation::<13, 169, 170>::$constructor($($argument),*)?),
            19 => $inner::Board19($implementation::<19, 361, 362>::$constructor($($argument),*)?),
            unsupported => return Err(unsupported_go_board_size(unsupported)),
        }
    };
}

/// Call `$method` on whichever board-size variant `$inner` holds.
macro_rules! dispatch_go_board_inner {
    ($inner:expr, $method:ident $(, $argument:expr)* $(,)?) => {
        match $inner {
            Self::Board5(value) => value.$method($($argument),*),
            Self::Board9(value) => value.$method($($argument),*),
            Self::Board13(value) => value.$method($($argument),*),
            Self::Board19(value) => value.$method($($argument),*),
        }
    };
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

fn ensure_callable(predictor: &Bound<'_, PyAny>) -> PyResult<()> {
    if !predictor.is_callable() {
        return Err(PyValueError::new_err("Go predictor must be callable"));
    }

    Ok(())
}

/// Start Go self-play; see `self_play::start_engine`.
#[pyfunction]
#[expect(
    clippy::too_many_arguments,
    reason = "the Go rules, the MCTSConfig, and the first checkpoint, as Python passes them"
)]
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

/// Resume a snapshot, or return None when it cannot resume; see `self_play::restore_engine`.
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

define_go_board_inner!(GoSearchTreeInner, SizedGoSearchTree);

impl GoSearchTreeInner {
    fn search(
        &mut self,
        predictor: &Bound<'_, PyAny>,
        limit: mcts_py::SearchLimit,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        dispatch_go_board_inner!(
            self,
            search,
            predictor,
            limit,
            leaf_parallelism,
            action_temperature
        )
    }

    fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        dispatch_go_board_inner!(self, play, action, reuse_subtree)
    }

    fn is_terminal(&self) -> bool {
        dispatch_go_board_inner!(self, is_terminal)
    }

    fn black_to_move(&self) -> bool {
        dispatch_go_board_inner!(self, black_to_move)
    }

    fn black_score_margin(&self) -> f32 {
        dispatch_go_board_inner!(self, black_score_margin)
    }

    fn root_visit_count(&self) -> u32 {
        dispatch_go_board_inner!(self, root_visit_count)
    }
}

/// One Go game and its persistent search tree, for move-by-move engines.
#[pyclass]
struct GoSearchTree {
    inner: GoSearchTreeInner,
    predictor: Py<PyAny>,
}

#[pymethods]
impl GoSearchTree {
    /// Start from an empty board and play `moves`.
    #[new]
    fn new(
        board_size: usize,
        komi: f32,
        moves: Vec<usize>,
        predictor: Bound<'_, PyAny>,
        c_puct: f32,
        rng_seed: u64,
    ) -> PyResult<Self> {
        ensure_callable(&predictor)?;

        Ok(Self {
            inner: construct_go_board_inner!(
                GoSearchTreeInner,
                board_size,
                SizedGoSearchTree::new(komi, &moves, c_puct, rng_seed)
            ),
            predictor: predictor.unbind(),
        })
    }

    fn search(
        &mut self,
        py: Python<'_>,
        move_time_ms: u64,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.inner.search(
            self.predictor.bind(py),
            mcts_py::move_time_limit(move_time_ms)?,
            leaf_parallelism,
            action_temperature,
        )
    }

    fn search_visits(
        &mut self,
        py: Python<'_>,
        mcts_visits_per_move: usize,
        leaf_parallelism: usize,
        action_temperature: f32,
    ) -> PyResult<mcts_py::SearchOutcome> {
        self.inner.search(
            self.predictor.bind(py),
            mcts_py::SearchLimit::Visits(mcts_py::positive(
                "mcts_visits_per_move",
                mcts_visits_per_move,
            )?),
            leaf_parallelism,
            action_temperature,
        )
    }

    fn play(&mut self, action: usize, reuse_subtree: bool) -> PyResult<bool> {
        self.inner.play(action, reuse_subtree)
    }

    #[getter]
    fn is_terminal(&self) -> bool {
        self.inner.is_terminal()
    }

    #[getter]
    fn black_to_move(&self) -> bool {
        self.inner.black_to_move()
    }

    #[getter]
    fn black_score_margin(&self) -> f32 {
        self.inner.black_score_margin()
    }

    #[getter]
    fn root_visit_count(&self) -> u32 {
        self.inner.root_visit_count()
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
