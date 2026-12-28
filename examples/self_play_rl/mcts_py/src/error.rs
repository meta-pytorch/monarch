/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The self-play engine's errors and their conversion to Python exceptions.

use mcts_engine::CaptureError;
use mcts_engine::StartError;
use mcts_engine::StreamError;
use pyo3::PyErr;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyValueError;
use pyo3::panic::PanicException;
use pyo3::prelude::*;

/// A self-play engine failure, raised in Python by `From<Error> for PyErr`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The engine rejected its settings or snapshot and did not start.
    #[error(transparent)]
    Start(#[from] StartError),
    /// The running engine stopped.
    #[error(transparent)]
    Stream(#[from] StreamError),
    /// The engine's games could not be captured.
    #[error(transparent)]
    Capture(#[from] CaptureError),
    /// A Python argument is invalid.
    #[error("{0}")]
    InvalidArgument(String),
}

impl From<Error> for PyErr {
    /// Raise `ValueError` for invalid arguments, settings, and snapshots, and `RuntimeError` otherwise.
    ///
    /// An engine thread that panicked raises `PanicException`, which derives from
    /// `BaseException`, so `except Exception` cannot treat a bug as a recoverable
    /// failure. When a running engine stops on a Python predictor or game call, that
    /// exception becomes the `__cause__`, so its type and traceback survive.
    fn from(error: Error) -> Self {
        let message = error.to_string();

        let raised = match &error {
            Error::Stream(stream) if is_panic(stream) => PanicException::new_err(message),
            Error::Start(_) | Error::InvalidArgument(_) => PyValueError::new_err(message),
            Error::Stream(_) | Error::Capture(_) => PyRuntimeError::new_err(message),
        };

        if let Error::Stream(stream) = &error
            && let Some(cause) = stream_python_cause(stream)
        {
            Python::attach(|py| raised.set_cause(py, Some(cause.clone_ref(py))));
        }

        raised
    }
}

/// Return whether an engine thread panicked, through any `ThreadFailed` wrappers.
fn is_panic(error: &StreamError) -> bool {
    match error {
        StreamError::Panicked { .. } => true,
        StreamError::ThreadFailed { source, .. } => is_panic(source),
        _ => false,
    }
}

/// Return the Python exception at the root of an engine failure, through any `ThreadFailed` wrappers.
fn stream_python_cause(error: &StreamError) -> Option<&PyErr> {
    match error {
        StreamError::Game(source) => source.downcast_ref::<PyErr>(),
        StreamError::ThreadFailed { source, .. } => stream_python_cause(source),
        _ => None,
    }
}
