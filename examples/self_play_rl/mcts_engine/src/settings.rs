/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Engine settings and their validation.

use std::num::NonZeroUsize;
use std::time::Duration;

use mcts::Puct;

use crate::StartError;

/// Dirichlet noise mixed into every root's priors: `(1 - epsilon) * prior + epsilon * noise`.
#[derive(Clone, Copy, Debug)]
pub struct RootNoise {
    /// Dirichlet concentration; zero or less disables the noise.
    pub alpha: f64,
    /// Weight of the noise in each prior, in `[0, 1]`.
    pub epsilon: f32,
}

/// Search, batching, and sizing settings for one self-play engine.
#[derive(Clone, Copy, Debug)]
pub struct EngineSettings {
    /// PUCT exploration constant for every search.
    pub puct: Puct,
    /// Leaves one game may have in flight at once.
    pub leaf_parallelism: NonZeroUsize,
    /// Search visits for every move of every game, for the whole run.
    pub visits_per_move: NonZeroUsize,
    /// Root exploration noise, or None for none.
    pub root_noise: Option<RootNoise>,
    /// Base seed; each fresh worker derives its own seed from it.
    pub rng_seed: u64,
    /// Self-play worker threads.
    pub worker_threads: NonZeroUsize,
    /// Positions per predictor call when enough requests are queued.
    pub inference_batch_size: NonZeroUsize,
    /// Longest wait for another request while filling a batch.
    pub inference_batch_timeout: Duration,
    /// Inference requests that may queue before workers block.
    pub inference_queue_capacity: NonZeroUsize,
    /// Games each worker thread multiplexes at most; every worker has this many slots.
    pub max_active_games_per_worker: NonZeroUsize,
    /// Empty slots that open together as a cohort on the latest checkpoint; less than
    /// `max_active_games_per_worker × worker_threads`.
    pub checkpoint_game_cohort_size: usize,
}

impl EngineSettings {
    /// Reject a non-finite noise alpha, a noise epsilon outside `[0, 1]`, and a cohort that is
    /// not smaller than the game slots.
    pub(crate) fn validate(&self) -> Result<(), StartError> {
        if let Some(noise) = self.root_noise
            && !noise.alpha.is_finite()
        {
            return Err(StartError::InvalidSettings(
                "dirichlet_alpha must be finite".to_owned(),
            ));
        }

        if let Some(noise) = self.root_noise
            && !(0.0..=1.0).contains(&noise.epsilon)
        {
            return Err(StartError::InvalidSettings(format!(
                "root noise epsilon {} must be in [0, 1]",
                noise.epsilon,
            )));
        }

        let game_slots = self
            .max_active_games_per_worker
            .get()
            .checked_mul(self.worker_threads.get())
            .ok_or_else(|| {
                StartError::InvalidSettings("self-play active game slot total overflow".to_owned())
            })?;

        if self.checkpoint_game_cohort_size >= game_slots {
            return Err(StartError::InvalidSettings(format!(
                "checkpoint game cohort size {} must be less than the {game_slots} active game slots",
                self.checkpoint_game_cohort_size,
            )));
        }

        Ok(())
    }

    /// Return the engine's game slots: `max_active_games_per_worker` for every worker.
    ///
    /// `validate` rejects settings whose slot count overflows.
    pub(crate) fn game_slots(&self) -> usize {
        self.max_active_games_per_worker
            .get()
            .saturating_mul(self.worker_threads.get())
    }
}

/// Return valid settings with these sizes, one leaf per game, and no root noise.
#[cfg(test)]
pub(crate) fn test_settings(
    max_active_games_per_worker: usize,
    checkpoint_game_cohort_size: usize,
    inference_batch_size: usize,
    worker_threads: usize,
) -> EngineSettings {
    EngineSettings {
        puct: Puct::try_new(1.0).expect("a positive PUCT constant should be valid"),
        leaf_parallelism: NonZeroUsize::MIN,
        visits_per_move: NonZeroUsize::new(2).expect("2 is positive"),
        root_noise: None,
        rng_seed: 7,
        worker_threads: NonZeroUsize::new(worker_threads).expect("tests use a worker"),
        inference_batch_size: NonZeroUsize::new(inference_batch_size)
            .expect("tests use a positive batch size"),
        inference_batch_timeout: Duration::from_micros(100),
        inference_queue_capacity: NonZeroUsize::new(16).expect("16 is positive"),
        max_active_games_per_worker: NonZeroUsize::new(max_active_games_per_worker)
            .expect("tests use a positive game count"),
        checkpoint_game_cohort_size,
    }
}

#[cfg(test)]
mod tests {
    use super::test_settings;

    #[test]
    fn checkpoint_cohort_must_leave_an_active_game() {
        test_settings(320, 256, 256, 4)
            .validate()
            .expect("the tuned Chess limits should be valid");

        assert!(
            test_settings(64, 256, 256, 4).validate().is_err(),
            "a cohort cannot consume every slot",
        );
    }
}
