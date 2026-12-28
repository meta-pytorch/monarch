/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Snapshots of active self-play games, without their search trees.
//!
//! A game is stored as its played actions and policy targets. A restore replays
//! the actions from the game's initial state, which works for any
//! deterministic game. The byte form is the SHA-256 of the payload, then the
//! payload: an `EngineSnapshot` encoded with bincode's standard configuration.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::mpsc::Sender;

use mcts::GameState;
use mcts::PolicyTarget;
use serde::Deserialize;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

use crate::Checkpoint;
use crate::CohortAdmission;
use crate::SelfPlayGame;
use crate::error::ReplayError;
use crate::error::RestoreError;
use crate::error::SnapshotError;
use crate::worker::Episode;
use crate::worker::MoveRecord;
use crate::worker::Worker;

/// One active game: its identity, pinned checkpoint, and played moves.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct EpisodeSnapshot {
    /// Worker-local episode identifier, preserved across snapshots.
    pub episode_id: u64,
    /// Checkpoint identity and settings pinned when this game started.
    pub checkpoint: Checkpoint,
    /// The action played and the policy target recorded at each move, in move order.
    pub moves: Vec<(usize, PolicyTarget)>,
}

/// Active games and deterministic restart state for one self-play worker.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct WorkerSnapshot {
    /// Index of the self-play worker that owns these games.
    pub worker_index: usize,
    /// Identifier to assign when this worker starts its next game.
    pub next_episode_id: u64,
    /// Random seed to use when restarting the worker.
    pub restart_seed: u64,
    /// Number of worker restarts used to derive deterministic seeds.
    pub restart_count: u64,
    /// Active games owned by this worker.
    pub episodes: Vec<EpisodeSnapshot>,
}

/// The engine's current checkpoint and every worker's games: all a restore needs except predictors.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct EngineSnapshot {
    /// The newest cohort's checkpoint, which new games start on after a restore.
    pub checkpoint: Checkpoint,
    /// One snapshot per worker.
    pub workers: Vec<WorkerSnapshot>,
}

/// Encoded games and the checkpoint versions they need, from `SelfPlayEngine::snapshot`.
pub struct EncodedSnapshot {
    /// The bytes `SelfPlayEngine::restore` decodes.
    pub bytes: Vec<u8>,
    /// Every version a restored game or the current checkpoint needs a predictor for.
    pub checkpoint_versions: BTreeSet<i64>,
}

const DIGEST_SIZE: usize = 32;

/// A request to one worker for its snapshot, answered between search passes.
pub(crate) struct WorkerSnapshotRequest {
    pub(crate) response_tx: Sender<WorkerSnapshot>,
}

/// A worker's replayed games and restart state, ready to run.
pub(crate) struct RestoredWorker<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) episodes: Vec<Episode<Game>>,
    pub(crate) next_episode_id: u64,
    pub(crate) restart_seed: u64,
    pub(crate) restart_count: u64,
}

impl EngineSnapshot {
    /// Return the sorted checkpoint versions that a restore needs predictors for.
    pub(crate) fn required_checkpoint_versions(&self) -> Vec<i64> {
        let mut versions = BTreeSet::from([self.checkpoint.checkpoint_version]);

        versions.extend(
            self.episodes()
                .map(|episode| episode.checkpoint.checkpoint_version),
        );

        versions.into_iter().collect()
    }

    /// Encode in the byte form described in the module documentation.
    pub(crate) fn encode(&self) -> EncodedSnapshot {
        let payload = bincode::serde::encode_to_vec(self, bincode::config::standard())
            .expect("a snapshot holds only plain integers and lists");

        let mut bytes = Vec::with_capacity(DIGEST_SIZE + payload.len());
        bytes.extend_from_slice(&Sha256::digest(&payload));
        bytes.extend_from_slice(&payload);

        EncodedSnapshot {
            bytes,
            checkpoint_versions: self.required_checkpoint_versions().into_iter().collect(),
        }
    }

    /// Decode bytes that `encode` wrote; reject a corrupt payload.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let (digest, payload) = bytes
            .split_at_checked(DIGEST_SIZE)
            .ok_or(SnapshotError::Truncated)?;

        if Sha256::digest(payload).as_slice() != digest {
            return Err(SnapshotError::ChecksumMismatch);
        }

        let (snapshot, read) =
            bincode::serde::decode_from_slice::<Self, _>(payload, bincode::config::standard())
                .map_err(|error| SnapshotError::Payload(error.to_string()))?;

        if read != payload.len() {
            return Err(SnapshotError::Payload(format!(
                "{} trailing bytes",
                payload.len() - read
            )));
        }

        Ok(snapshot)
    }

    fn episodes(&self) -> impl Iterator<Item = &EpisodeSnapshot> {
        self.workers.iter().flat_map(|worker| &worker.episodes)
    }

    /// Check generations, then replay every game and rebuild cohort admission.
    ///
    /// Reject a worker count other than `worker_threads`, worker indices other
    /// than `0..worker_threads`, a game generation newer than the current one, a
    /// generation pinned to two versions, and a current checkpoint version missing
    /// from `predictors`. Drop, and log, each game whose version has no predictor
    /// or that does not replay to a position that has not ended. Return the
    /// restored workers in index order.
    pub(crate) fn restore<Game>(
        self,
        game: &Game,
        worker_threads: usize,
        predictors: &BTreeMap<i64, Arc<Game::Predictor>>,
    ) -> Result<(CohortAdmission<Game::Predictor>, Vec<RestoredWorker<Game>>), RestoreError>
    where
        Game: SelfPlayGame,
    {
        self.validate_generations()?;

        let admission = {
            let version = self.checkpoint.checkpoint_version;

            let predictor = predictors
                .get(&version)
                .map(Arc::clone)
                .ok_or(RestoreError::MissingCheckpoint(version))?;

            CohortAdmission::from_snapshot(self.checkpoint, predictor)
        };

        let workers = {
            if self.workers.len() != worker_threads {
                return Err(RestoreError::WorkerCount {
                    found: self.workers.len(),
                    expected: worker_threads,
                });
            }

            let mut workers = self.workers;
            workers.sort_by_key(|worker| worker.worker_index);

            if let Some((expected, worker)) = workers
                .iter()
                .enumerate()
                .find(|(expected, worker)| worker.worker_index != *expected)
            {
                return Err(RestoreError::WorkerIndex {
                    found: worker.worker_index,
                    expected,
                });
            }

            workers
        };

        let workers = workers
            .into_iter()
            .map(|worker| RestoredWorker {
                episodes: worker
                    .episodes
                    .into_iter()
                    .filter_map(|episode| {
                        let episode_id = episode.episode_id;

                        Episode::restore(game, episode, predictors)
                            .inspect_err(|error| {
                                tracing::warn!(episode_id, %error, "dropped a restored self-play game");
                            })
                            .ok()
                    })
                    .collect(),
                next_episode_id: worker.next_episode_id,
                restart_seed: worker.restart_seed,
                restart_count: worker.restart_count.wrapping_add(1),
            })
            .collect();

        Ok((admission, workers))
    }

    /// Reject a game generation newer than the current one, or one generation pinned to two versions.
    ///
    /// Inference batches hold one generation and use the predictor of its first
    /// request, so each generation must name exactly one checkpoint version.
    fn validate_generations(&self) -> Result<(), RestoreError> {
        let current = self.checkpoint.generation;
        let mut versions = BTreeMap::from([(current, self.checkpoint.checkpoint_version)]);

        for episode in self.episodes() {
            let Checkpoint {
                generation,
                checkpoint_version,
                ..
            } = episode.checkpoint;

            if generation > current {
                return Err(RestoreError::FutureGeneration {
                    generation,
                    current,
                });
            }

            if let Some(first) = versions.insert(generation, checkpoint_version)
                && first != checkpoint_version
            {
                return Err(RestoreError::ConflictingGeneration {
                    generation,
                    first,
                    second: checkpoint_version,
                });
            }
        }

        Ok(())
    }
}

impl<Game> Worker<Game>
where
    Game: SelfPlayGame,
{
    /// Snapshot every active game and derive the seed a restarted worker will use.
    pub(crate) fn snapshot(&self) -> WorkerSnapshot {
        let restart_seed = self.next_episode_id
            ^ (self.worker_index as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ self
                .restart_count
                .wrapping_add(1)
                .wrapping_mul(0xBF58_476D_1CE4_E5B9);

        WorkerSnapshot {
            worker_index: self.worker_index,
            next_episode_id: self.next_episode_id,
            restart_seed,
            restart_count: self.restart_count,
            episodes: self
                .episodes
                .iter()
                .flatten()
                .map(Episode::snapshot)
                .collect(),
        }
    }
}

impl<Game> Episode<Game>
where
    Game: SelfPlayGame,
{
    fn snapshot(&self) -> EpisodeSnapshot {
        EpisodeSnapshot {
            episode_id: self.episode_id,
            checkpoint: self.checkpoint,
            moves: self
                .played_moves
                .iter()
                .map(|record| (record.action, record.policy_target.clone()))
                .collect(),
        }
    }

    /// Replay a snapshotted game from the initial state with a fresh tree; its root needs a new prediction.
    ///
    /// Reject a checkpoint version missing from `predictors`, an illegal action,
    /// a policy target that does not fit the action space, and a replay that ends
    /// in a terminal or adjudicated position; the caller drops such a game.
    fn restore(
        game: &Game,
        snapshot: EpisodeSnapshot,
        predictors: &BTreeMap<i64, Arc<Game::Predictor>>,
    ) -> Result<Self, ReplayError> {
        let predictor = predictors
            .get(&snapshot.checkpoint.checkpoint_version)
            .ok_or(ReplayError::MissingCheckpoint(
                snapshot.checkpoint.checkpoint_version,
            ))?;

        let mut state = game.initial_state();
        let action_count = state.action_count();
        let mut played_moves = Vec::with_capacity(snapshot.moves.len());

        for (action, policy_target) in snapshot.moves {
            policy_target.validate(action_count)?;

            let next_state = state
                .step(action)
                .map_err(|error| ReplayError::Game(Box::new(error)))?;

            played_moves.push(MoveRecord {
                state,
                action,
                policy_target,
            });

            state = next_state;
        }

        let move_index = played_moves.len();

        if state.is_terminal() || game.should_adjudicate(&state, move_index) {
            return Err(ReplayError::Finished);
        }

        Ok(Self::new(
            game,
            snapshot.episode_id,
            state,
            played_moves,
            (snapshot.checkpoint, Arc::clone(predictor)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use mcts::PolicyTarget;

    use super::EngineSnapshot;
    use crate::error::RestoreError;
    use crate::test_support::TestGame;
    use crate::test_support::TestPredictor;
    use crate::test_support::TestState;
    use crate::worker::MoveRecord;
    use crate::worker::tests::TestWorker;
    use crate::worker::tests::worker_with_two_cohorts;

    /// Return a snapshot of a worker with two pinned games whose first game has played two moves.
    fn snapshot() -> (TestWorker, EngineSnapshot) {
        let (admission, mut test) = worker_with_two_cohorts();

        let episode = test.worker.episodes[0]
            .as_mut()
            .expect("the first slot holds an episode");

        episode.move_index = 2;

        episode.played_moves = (0..2)
            .map(|moves| MoveRecord {
                state: TestState { moves },
                action: moves,
                policy_target: PolicyTarget::new(&[1, 1], &[0, 1]),
            })
            .collect();

        let snapshot = EngineSnapshot {
            checkpoint: admission.lock().unwrap().checkpoint(),
            workers: vec![test.worker.snapshot()],
        };

        (test, snapshot)
    }

    fn restore(
        snapshot: EngineSnapshot,
        predictors: &BTreeMap<i64, Arc<i64>>,
    ) -> Result<Vec<super::RestoredWorker<TestGame>>, RestoreError> {
        let game = TestGame {
            predictor: TestPredictor::Uniform,
        };

        snapshot
            .restore(&game, 1, predictors)
            .map(|(_, workers)| workers)
    }

    fn both_predictors() -> BTreeMap<i64, Arc<i64>> {
        BTreeMap::from([(0, Arc::new(0)), (1, Arc::new(1))])
    }

    #[test]
    fn restored_games_replay_their_moves_with_their_pinned_predictors() {
        let (test, snapshot) = snapshot();
        assert_eq!(snapshot.required_checkpoint_versions(), vec![0, 1]);
        let target = PolicyTarget::new(&[1, 1], &[0, 1]);

        assert_eq!(
            snapshot.workers[0].episodes[0].moves,
            vec![(0, target.clone()), (1, target)],
            "the snapshot keeps each played action and its policy target"
        );

        let workers = restore(snapshot, &both_predictors())
            .expect("a snapshot with every pinned predictor should restore");

        let worker = &workers[0];
        assert_eq!(worker.restart_count, 1, "a restore counts one more restart");
        assert_eq!(worker.next_episode_id, test.worker.next_episode_id);

        assert_eq!(
            worker
                .episodes
                .iter()
                .map(|episode| (
                    episode.episode_id,
                    episode.checkpoint.generation,
                    *episode.predictor,
                    episode.checkpoint.temperature_moves
                ))
                .collect::<Vec<_>>(),
            test.worker
                .episodes
                .iter()
                .flatten()
                .zip([(0, 0, 2), (1, 1, 3)])
                .map(|(episode, (generation, predictor, temperature_moves))| (
                    episode.episode_id,
                    generation,
                    predictor,
                    temperature_moves
                ))
                .collect::<Vec<_>>(),
            "each episode keeps its id, predictor, and temperature moves"
        );

        let first = &worker.episodes[0];
        assert_eq!(first.search.state().moves, 2, "two replayed moves");
        assert_eq!(first.move_index, 2);

        assert_eq!(
            first
                .played_moves
                .iter()
                .map(|record| (record.state.moves, record.action))
                .collect::<Vec<_>>(),
            vec![(0, 0), (1, 1)],
            "each record holds the position before its action"
        );

        assert!(
            worker
                .episodes
                .iter()
                .all(|episode| !episode.search.is_expanded() && !episode.search.is_awaiting_root()),
            "search trees are not persisted, so every root needs a new prediction"
        );
    }

    #[test]
    fn snapshots_round_trip_through_bytes() {
        let (_, snapshot) = snapshot();
        let encoded = snapshot.encode();

        assert_eq!(
            EngineSnapshot::decode(&encoded.bytes).expect("the snapshot should decode"),
            snapshot
        );

        assert_eq!(encoded.checkpoint_versions, BTreeSet::from([0, 1]));
    }
}
