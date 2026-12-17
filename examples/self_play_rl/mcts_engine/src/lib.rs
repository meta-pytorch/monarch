/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The self-play engine: many games per worker thread on top of the `mcts`
//! search algorithm.
//!
//! Each game is a `mcts::SearchTree` driven through `select` and
//! `apply_prediction`. Inference is batched across workers by predictor
//! generation; new games start in cohorts on the latest checkpoint; and
//! snapshots store each game as its moves, replayed for recovery. A
//! `SelfPlayEngine` yields completed games in batches, takes newer checkpoints,
//! encodes snapshots as bytes, and shuts down. It does no file I/O. This crate
//! has no Python dependency; `mcts_py` wraps it for Python.

use std::sync::Mutex;
use std::sync::MutexGuard;

use mcts::GameState;
use mcts::ModelPrediction;

mod admission;
mod engine;
mod error;
mod inference;
mod output;
mod settings;
mod snapshot;
#[cfg(test)]
mod test_support;
mod worker;

pub use admission::Checkpoint;
pub use admission::CohortAdmission;
pub use engine::SelfPlayEngine;
pub use error::CaptureError;
pub use error::StartError;
pub use error::StreamError;
pub use output::CompletedBatch;
pub use output::EngineProgress;
pub use output::StreamOutputReceiver;
pub use settings::EngineSettings;
pub use settings::RootNoise;
pub use snapshot::EncodedSnapshot;

/// Lock an engine mutex.
///
/// A lock is poisoned only after a holder panicked. An engine thread panic already
/// stopped the engine, and a caller's panic already reached the caller.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .expect("a lock holder panicked, which already failed the engine or the call")
}

/// Game rules, prediction, and example conversion for pinned streaming self-play.
///
/// The engine assumes a deterministic two-player game in which every move passes
/// the turn, as the search tree does: a snapshot replays its actions from
/// `initial_state`, and a record's outcome flips sign once per move between the
/// record and the final position.
pub trait SelfPlayGame: Clone + Send + 'static {
    /// Predictor handle shared by games pinned to the same checkpoint.
    type Predictor: Send + Sync + 'static;
    /// Position type used during tree traversal.
    type State: GameState + Send + 'static;
    /// Model output type for one position.
    type Prediction: ModelPrediction + Send + 'static;
    /// Finished training record emitted to the consumer.
    type Example: Send + 'static;

    /// Predictor calls that may run at once; the engine starts at most this many predictor threads.
    const MAX_IN_FLIGHT_PREDICTIONS: usize = 1;

    /// Create the initial position for a new self-play game.
    fn initial_state(&self) -> Self::State;

    /// Predict non-terminal positions in input order using the supplied pinned predictor handle.
    ///
    /// Return exactly one prediction per state; the engine panics on any other count.
    /// Check external predictor output here and return its failures as errors.
    fn predict_batch(
        &self,
        predictor: &Self::Predictor,
        states: &[Self::State],
    ) -> Result<Vec<Self::Prediction>, <Self::State as GameState>::Error>;

    /// Build the training example for a searched position.
    ///
    /// `policy` holds visit probabilities over the full action space, and
    /// `outcome` is the final result from `state`'s side-to-move perspective.
    fn training_example(
        &self,
        state: &Self::State,
        policy: Vec<f32>,
        outcome: f32,
    ) -> Self::Example;

    /// Return allowed root moves; the default is every legal action.
    fn root_legal_actions(&self, state: &Self::State, move_index: usize) -> Vec<usize> {
        let _ = move_index;

        state.legal_actions()
    }

    /// Return action temperature for this move; the default switches from one to zero after temperature_moves.
    fn action_temperature(&self, move_index: usize, temperature_moves: usize) -> f32 {
        if move_index < temperature_moves {
            1.0
        } else {
            0.0
        }
    }

    /// Return whether a nonterminal position must end because of the game-specific move limit.
    fn should_adjudicate(&self, state: &Self::State, move_index: usize) -> bool;
}

#[derive(Clone, Default)]
/// Search and inference counters accumulated across one `StreamOutput`.
pub struct EngineMetrics {
    /// Search visits completed, including terminal leaves.
    pub visits_completed: usize,
    /// Predictor calls completed.
    pub inference_batches: usize,
    /// Positions processed by predictor calls.
    pub inference_items: usize,
    /// Time waiting for the first request of an inference batch.
    pub first_request_wait_time_us: usize,
    /// Time waiting for more requests after the first request arrived.
    pub batch_fill_time_us: usize,
    /// Elapsed time spent running predictor callbacks.
    pub predictor_time_us: usize,
}

impl EngineMetrics {
    /// Add counters and elapsed timings from another `EngineMetrics`.
    pub fn combine(&mut self, other: Self) {
        self.visits_completed += other.visits_completed;
        self.inference_batches += other.inference_batches;
        self.inference_items += other.inference_items;
        self.first_request_wait_time_us += other.first_request_wait_time_us;
        self.batch_fill_time_us += other.batch_fill_time_us;
        self.predictor_time_us += other.predictor_time_us;
    }
}

/// Completed games and progress since the previous stream output.
pub struct StreamOutput<Example> {
    /// Finished games made available by this output.
    pub completed_games: Vec<CompletedEpisode<Example>>,
    /// Moves searched and played since the previous output.
    pub move_searches: usize,
    /// Timing and batching measurements for this output.
    pub metrics: EngineMetrics,
}

/// Training examples from one finished game and the episode identity that deduplicates it.
pub struct CompletedEpisode<Example> {
    /// One training example per played move, in move order.
    pub examples: Vec<Example>,
    /// Index of the self-play worker that owns this episode.
    pub worker_index: usize,
    /// Worker-local episode identifier, preserved across snapshots.
    pub episode_id: u64,
}
