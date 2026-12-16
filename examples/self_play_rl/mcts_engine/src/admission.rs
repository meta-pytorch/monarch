/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Cohort admission: when new games start, and which checkpoint they start on.

use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
/// Checkpoint identity and the move-sampling setting a game keeps from its start until it ends.
pub struct Checkpoint {
    /// This engine's count of checkpoint switches: zero at start, plus one each time
    /// a cohort opens on a newer checkpoint. Inference batches hold one generation,
    /// so a batch never mixes predictors. Two engines can give one version different
    /// generations.
    pub generation: usize,
    /// The learner's version of these weights, the same in every engine. Snapshots,
    /// the learner's model archive, and restore name checkpoints by version.
    pub checkpoint_version: i64,
    /// Moves sampled in proportion to visit counts before play turns greedy.
    pub temperature_moves: usize,
}

/// Engine-wide game slots, and the checkpoint that new games start on.
///
/// A finished game is not replaced: its slot stays empty. When `cohort_size`
/// slots are empty, they all open together as a cohort on the latest checkpoint
/// from `set_latest`, or on the current one again if no newer checkpoint came.
/// Workers fill open slots with `start_game`. With a cohort size of zero or one,
/// each slot opens again as soon as its game finishes.
pub struct CohortAdmission<Predictor> {
    /// The checkpoint of the newest cohort, and its predictor.
    checkpoint: Checkpoint,
    predictor: Arc<Predictor>,
    /// The latest checkpoint from `set_latest`, until a cohort opens on it.
    latest: Option<(Checkpoint, Arc<Predictor>)>,
    active_games: usize,
    open_slots: usize,
    capacity: usize,
    cohort_size: usize,
}

impl<Predictor> CohortAdmission<Predictor> {
    /// Start at generation zero with a predictor and the temperature moves for new games.
    pub fn new(predictor: Predictor, checkpoint_version: i64, temperature_moves: usize) -> Self {
        Self::from_snapshot(
            Checkpoint {
                generation: 0,
                checkpoint_version,
                temperature_moves,
            },
            Arc::new(predictor),
        )
    }

    /// Resume with the restored current checkpoint and its predictor.
    pub(crate) fn from_snapshot(checkpoint: Checkpoint, predictor: Arc<Predictor>) -> Self {
        Self {
            checkpoint,
            predictor,
            latest: None,
            active_games: 0,
            open_slots: 0,
            capacity: 0,
            cohort_size: 0,
        }
    }

    /// Keep a predictor and its temperature moves for the next cohort.
    ///
    /// It replaces an earlier latest checkpoint that no cohort used. Running
    /// games keep their own checkpoints.
    pub fn set_latest(
        &mut self,
        predictor: Predictor,
        checkpoint_version: i64,
        temperature_moves: usize,
    ) {
        let checkpoint = Checkpoint {
            generation: self.checkpoint.generation.wrapping_add(1),
            checkpoint_version,
            temperature_moves,
        };

        self.latest = Some((checkpoint, Arc::new(predictor)));
    }

    /// Return the newest cohort's checkpoint.
    pub fn checkpoint(&self) -> Checkpoint {
        self.checkpoint
    }

    /// Set the engine-wide slot count and cohort size, with `active_games` already restored.
    ///
    /// Every empty slot opens at once. Restored games may exceed the capacity;
    /// no slot opens until they drop below it. The cohort size must be less than
    /// the capacity, as `EngineSettings::validate` guarantees.
    pub(crate) fn configure(&mut self, capacity: usize, cohort_size: usize, active_games: usize) {
        assert!(
            cohort_size < capacity,
            "cohort size {cohort_size} must be less than {capacity} slots",
        );

        self.capacity = capacity;
        self.cohort_size = cohort_size;
        self.active_games = active_games;
        self.open_slots = capacity.saturating_sub(active_games);
    }

    /// Take an open slot for a new game, and return the newest cohort's checkpoint and predictor.
    ///
    /// Return None when no slot is open. The game keeps both until it ends.
    pub(crate) fn start_game(&mut self) -> Option<(Checkpoint, Arc<Predictor>)> {
        if self.open_slots == 0 {
            return None;
        }

        self.open_slots -= 1;
        self.active_games += 1;

        Some((self.checkpoint, Arc::clone(&self.predictor)))
    }

    /// Empty a finished game's slot, and open a cohort when enough slots are empty.
    pub(crate) fn finish_game(&mut self) {
        self.active_games -= 1;

        let empty_slots = self
            .capacity
            .saturating_sub(self.active_games + self.open_slots);

        if empty_slots > 0 && empty_slots >= self.cohort_size {
            self.open_slots += empty_slots;

            if let Some((checkpoint, predictor)) = self.latest.take() {
                self.checkpoint = checkpoint;
                self.predictor = predictor;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CohortAdmission;

    #[test]
    fn a_cohort_opens_on_the_latest_checkpoint_when_enough_slots_are_empty() {
        let mut admission = CohortAdmission::new((), 0, 0);
        admission.configure(4, 2, 0);

        for _ in 0..4 {
            assert_eq!(
                admission
                    .start_game()
                    .map(|(checkpoint, _)| checkpoint.generation),
                Some(0)
            );
        }

        assert!(admission.start_game().is_none(), "every slot holds a game");

        admission.set_latest((), 1, 0);
        admission.set_latest((), 2, 0);
        admission.finish_game();

        assert!(
            admission.start_game().is_none(),
            "one empty slot is not a cohort"
        );

        admission.finish_game();

        assert_eq!(
            admission.checkpoint().checkpoint_version,
            2,
            "the cohort skips version 1"
        );

        for _ in 0..2 {
            assert_eq!(
                admission
                    .start_game()
                    .map(|(checkpoint, _)| checkpoint.generation),
                Some(1)
            );
        }

        assert!(admission.start_game().is_none());
    }
}
