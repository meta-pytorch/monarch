/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Errors of a self-play engine: starting it and running it.

use std::error::Error;
use std::sync::Arc;

/// Failure that keeps a self-play engine from starting. It returns before any thread starts.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The engine settings are invalid.
    #[error("{0}")]
    InvalidSettings(String),
}

/// Failure that stops a running self-play engine. The consumer receives it in place of the next output.
#[derive(Clone, Debug, thiserror::Error)]
pub enum StreamError {
    /// A game rule or predictor call failed; holds the game's error, shared by every request it fails.
    #[error("{0}")]
    Game(Arc<dyn Error + Send + Sync>),
    /// Every predictor thread stopped while this worker still had requests in flight.
    #[error("mcts engine predictor threads stopped with {in_flight} requests in flight")]
    InferenceStopped { in_flight: usize },
    /// The named thread panicked with `message`.
    #[error("{thread} thread panicked: {message}")]
    Panicked { thread: String, message: String },
    /// The named thread returned without an error before shutdown.
    #[error("{thread} thread returned before shutdown")]
    StoppedEarly { thread: String },
    /// The named thread failed with `source`.
    #[error("{thread} thread failed: {source}")]
    ThreadFailed {
        thread: String,
        source: Box<StreamError>,
    },
    /// Every worker and predictor thread stopped before shutdown without reporting why.
    #[error("mcts self-play engine threads stopped unexpectedly")]
    ThreadsStopped,
}

impl StreamError {
    /// Wrap a game or predictor error.
    pub(crate) fn game(error: impl Error + Send + Sync + 'static) -> Self {
        Self::Game(Arc::new(error))
    }
}
