/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Errors of a self-play engine: starting it, running it, and capturing its games.

use std::any::Any;
use std::error::Error;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use mcts::PolicyTargetError;

/// Failure that keeps a self-play engine from starting. It returns before any thread starts.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The engine settings are invalid.
    #[error("{0}")]
    InvalidSettings(String),
}

/// Why a snapshot cannot resume in this engine.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RestoreError {
    /// The snapshot's worker count differs from the engine's worker threads.
    #[error("self-play snapshot has {found} workers, expected {expected}")]
    WorkerCount { found: usize, expected: usize },
    /// The snapshot's worker indices, in order, are not 0, 1, 2, and so on.
    #[error("self-play snapshot has worker index {found} where {expected} was expected")]
    WorkerIndex { found: usize, expected: usize },
    /// The snapshot's current checkpoint version has no predictor.
    #[error("self-play snapshot requires checkpoint version {0}")]
    MissingCheckpoint(i64),
    /// A game's generation is newer than the snapshot's current generation.
    #[error(
        "self-play snapshot episode generation {generation} is newer than current generation {current}"
    )]
    FutureGeneration { generation: usize, current: usize },
    /// Two games, or a game and the current checkpoint, pin one generation to different versions.
    #[error(
        "self-play snapshot generation {generation} refers to checkpoints {first} and {second}"
    )]
    ConflictingGeneration {
        generation: usize,
        first: i64,
        second: i64,
    },
}

/// Why a restore drops a snapshotted game instead of resuming it.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ReplayError {
    /// The game is pinned to a checkpoint version that has no predictor.
    #[error("checkpoint version {0} is unavailable")]
    MissingCheckpoint(i64),
    /// The game rejects a replayed action; holds the game's error.
    #[error("{0}")]
    Game(Box<dyn Error + Send + Sync>),
    /// A policy target does not fit the action space.
    #[error(transparent)]
    PolicyTarget(#[from] PolicyTargetError),
    /// The replay ends in a terminal or adjudicated position.
    #[error("the game has already ended")]
    Finished,
}

/// Bytes that do not decode to an `EngineSnapshot`.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SnapshotError {
    /// The bytes end inside the digest.
    #[error("self-play snapshot is truncated")]
    Truncated,
    /// The payload's SHA-256 differs from the stored digest.
    #[error("self-play snapshot checksum does not match")]
    ChecksumMismatch,
    /// The payload is not a bincode `EngineSnapshot`, or bytes remain after it.
    #[error("self-play snapshot payload is invalid: {0}")]
    Payload(String),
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

/// Failure to capture a running engine's games. A capture never stops the engine.
#[derive(Debug, thiserror::Error)]
pub enum CaptureError {
    /// The engine has shut down or stopped on an error.
    #[error("mcts self-play engine shut down")]
    Shutdown,
    /// A worker stopped before it answered.
    #[error("self-play snapshot worker {worker_index} has stopped")]
    WorkerStopped { worker_index: usize },
    /// A worker did not answer in time.
    #[error("self-play snapshot worker {worker_index} did not answer within {timeout:?}")]
    Timeout {
        worker_index: usize,
        timeout: Duration,
    },
}

impl StreamError {
    /// Wrap a game or predictor error.
    pub(crate) fn game(error: impl Error + Send + Sync + 'static) -> Self {
        Self::Game(Arc::new(error))
    }
}

/// Join `handle`, turning a panic into `StreamError::Panicked` named after the thread.
pub(crate) fn join_thread<T>(handle: JoinHandle<T>) -> Result<T, StreamError> {
    let thread = handle.thread().name().unwrap_or("unnamed").to_owned();

    handle.join().map_err(|payload| StreamError::Panicked {
        thread,
        message: panic_message(payload.as_ref()),
    })
}

/// Return the message of a panic payload, which is a `&str` or `String` for `panic!` with a message.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}
