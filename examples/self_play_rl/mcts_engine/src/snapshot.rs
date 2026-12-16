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
//! deterministic game.

use std::collections::BTreeMap;
use std::sync::Arc;

use mcts::GameState;
use mcts::PolicyTarget;
use serde::Deserialize;
use serde::Serialize;

use crate::Checkpoint;
use crate::SelfPlayGame;
use crate::error::ReplayError;
use crate::worker::Episode;
use crate::worker::MoveRecord;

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
