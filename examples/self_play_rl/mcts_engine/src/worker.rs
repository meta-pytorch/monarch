/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Self-play episodes: one game's search, played moves, and training examples.

use std::cmp::Ordering as PriorityOrdering;
use std::sync::Arc;

use mcts::Applied;
use mcts::GameState;
use mcts::LeafRequest;
use mcts::PolicyTarget;
use mcts::SearchTree;
use mcts::UnknownLeaf;
use rand::rngs::StdRng;

use crate::Checkpoint;
use crate::CompletedEpisode;
use crate::EngineMetrics;
use crate::RootNoise;
use crate::SelfPlayGame;
use crate::inference::InferenceRequest;
use crate::inference::InferenceResponse;

/// A searched position, the action played from it, and its policy target, awaiting the game outcome.
pub(crate) struct MoveRecord<State> {
    /// Position that was searched.
    pub(crate) state: State,
    /// Action played from `state`.
    pub(crate) action: usize,
    /// Search-derived training policy for this position.
    pub(crate) policy_target: PolicyTarget,
}

/// One active game, its search, and the checkpoint and predictor pinned when it started.
pub(crate) struct Episode<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) episode_id: u64,
    pub(crate) search: SearchTree<Game::State>,
    pub(crate) played_moves: Vec<MoveRecord<Game::State>>,
    pub(crate) move_index: usize,
    pub(crate) checkpoint: Checkpoint,
    pub(crate) predictor: Arc<Game::Predictor>,
}

/// Mix `noise`, if any, into the priors of an expanded root.
fn apply_root_noise<State: GameState>(
    search: &mut SearchTree<State>,
    noise: Option<RootNoise>,
    rng: &mut StdRng,
) {
    let Some(RootNoise { alpha, epsilon }) = noise else {
        return;
    };

    search
        .apply_root_noise(alpha, epsilon, rng)
        .expect("EngineSettings::validate rejects a non-finite dirichlet alpha");
}

impl<Game> Episode<Game>
where
    Game: SelfPlayGame,
{
    /// Start a game at `state`, `move_index` moves in, with its played records, pinned to a checkpoint and predictor.
    pub(crate) fn new(
        game: &Game,
        episode_id: u64,
        state: Game::State,
        played_moves: Vec<MoveRecord<Game::State>>,
        (checkpoint, predictor): (Checkpoint, Arc<Game::Predictor>),
    ) -> Self {
        let move_index = played_moves.len();
        let root_legal_actions = game.root_legal_actions(&state, move_index);

        Self {
            episode_id,
            search: SearchTree::new(state, root_legal_actions),
            played_moves,
            move_index,
            checkpoint,
            predictor,
        }
    }

    /// Return whether the game needs a root prediction or can select another leaf.
    ///
    /// A searching game may hold up to `leaf_parallelism` pending leaves, and pending
    /// leaves count toward the move's `visits_per_move` budget.
    fn is_ready(&self, leaf_parallelism: usize, visits_per_move: usize) -> bool {
        if !self.search.is_expanded() {
            return !self.search.is_awaiting_root();
        }

        let pending = self.search.pending_leaves();

        pending < leaf_parallelism && self.search.visits_completed() + pending < visits_per_move
    }

    /// Return whether the move's `visits_per_move` budget is backed up and no leaf is pending.
    fn is_search_finished(&self, visits_per_move: usize) -> bool {
        self.search.is_expanded()
            && self.search.pending_leaves() == 0
            && self.search.visits_completed() >= visits_per_move
    }

    /// Order games so the one closest to finishing comes first.
    ///
    /// A later move wins, then more completed visits, then the older episode.
    fn cmp_priority(&self, other: &Self) -> PriorityOrdering {
        other
            .move_index
            .cmp(&self.move_index)
            .then_with(|| {
                other
                    .search
                    .visits_completed()
                    .cmp(&self.search.visits_completed())
            })
            .then_with(|| self.episode_id.cmp(&other.episode_id))
    }

    /// Build a request that evaluates `leaf` with this game's pinned predictor.
    fn inference_request(
        &self,
        worker_index: usize,
        episode_index: usize,
        leaf: LeafRequest<Game::State>,
    ) -> InferenceRequest<Game> {
        InferenceRequest {
            worker_index,
            episode_index,
            leaf: leaf.id,
            predictor_generation: self.checkpoint.generation,
            predictor: Arc::clone(&self.predictor),
            state: leaf.state,
        }
    }

    /// Apply a prediction to the root request or the pending leaf it answers.
    ///
    /// A root prediction expands the root and applies `root_noise`. Panic on a
    /// response that matches no pending request: the worker sent every request, and
    /// a slot is not reused while its game has one in flight.
    fn apply_prediction(
        &mut self,
        response: InferenceResponse<Game>,
        root_noise: Option<RootNoise>,
        rng: &mut StdRng,
        metrics: &mut EngineMetrics,
    ) {
        let applied = self
            .search
            .apply_prediction(response.leaf, &response.state, &response.prediction)
            .unwrap_or_else(|UnknownLeaf(leaf)| {
                panic!(
                    "episode slot {} has no pending request for leaf {leaf:?}",
                    response.episode_index,
                )
            });

        match applied {
            Applied::Root => apply_root_noise(&mut self.search, root_noise, rng),
            Applied::Leaf => metrics.visits_completed += 1,
        }
    }

    /// Make the chosen child the next root and reapply `root_noise` if it is already expanded.
    ///
    /// `action` must come from summarizing the finished search, so the expanded
    /// root has a child for it.
    fn advance_to_next_move(
        &mut self,
        game: &Game,
        action: usize,
        next_state: Game::State,
        root_noise: Option<RootNoise>,
        rng: &mut StdRng,
    ) {
        let root_legal_actions = game.root_legal_actions(&next_state, self.move_index);

        let reused = self
            .search
            .advance(action, next_state, root_legal_actions, true);

        assert!(
            reused,
            "the finished root has no child for chosen action {action}"
        );

        if self.search.is_expanded() {
            apply_root_noise(&mut self.search, root_noise, rng);
        }
    }

    /// Turn this game's pending records into training examples labeled with the outcome.
    ///
    /// `outcome_value` is the final position's value for its side to move. Every
    /// move passes the turn, so a record an odd number of moves before the end
    /// gets the negated value. Every policy target is valid: the worker built it
    /// from a finished search, or `Episode::restore` validated it.
    fn finalize_episode(
        &mut self,
        game: &Game,
        worker_index: usize,
        outcome_value: f32,
    ) -> CompletedEpisode<Game::Example> {
        let played_moves = std::mem::take(&mut self.played_moves);
        let final_move = played_moves.len();

        let examples = played_moves
            .into_iter()
            .enumerate()
            .map(|(move_index, record)| {
                let outcome = if (final_move - move_index).is_multiple_of(2) {
                    outcome_value
                } else {
                    -outcome_value
                };

                let policy = record
                    .policy_target
                    .into_policy(record.state.action_count())
                    .expect("played move policy targets are valid");

                game.training_example(&record.state, policy, outcome)
            })
            .collect();

        CompletedEpisode {
            examples,
            worker_index,
            episode_id: self.episode_id,
        }
    }
}
