/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Self-play worker threads that search, play, and finish games.

use std::cmp::Ordering as PriorityOrdering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::mpsc::SyncSender;
use std::sync::mpsc::TryRecvError;
use std::sync::mpsc::TrySendError;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use mcts::Applied;
use mcts::GameState;
use mcts::LeafRequest;
use mcts::PolicyTarget;
use mcts::Puct;
use mcts::SearchTree;
use mcts::Selected;
use mcts::UnknownLeaf;
use rand::SeedableRng;
use rand::rngs::StdRng;

use crate::Checkpoint;
use crate::CompletedEpisode;
use crate::EngineMetrics;
use crate::RootNoise;
use crate::SelfPlayGame;
use crate::StreamError;
use crate::admission::CohortAdmission;
use crate::inference::InferenceRequest;
use crate::inference::InferenceResponse;
use crate::snapshot::RestoredWorker;
use crate::snapshot::WorkerSnapshotRequest;

const STREAM_WORKER_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// Longest time an idle worker blocks for predictions before rechecking shutdown,
/// snapshot requests, and cohort admission, which arrive on no shared channel.
const STREAM_WORKER_IDLE_WAIT: Duration = Duration::from_millis(1);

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

/// Lock the engine's admission. It is poisoned only after another engine thread panicked, which stops the engine.
fn lock_admission<Predictor>(
    admission: &Mutex<CohortAdmission<Predictor>>,
) -> MutexGuard<'_, CohortAdmission<Predictor>> {
    admission
        .lock()
        .expect("an admission holder panicked and stopped the engine")
}

/// Completed games and progress counters one worker reports to the producer.
pub(crate) struct WorkerReport<Example> {
    pub(crate) completed_games: Vec<CompletedEpisode<Example>>,
    pub(crate) move_searches: usize,
    pub(crate) metrics: EngineMetrics,
}

/// Channels, shared state, and search settings for one self-play worker thread.
pub(crate) struct WorkerConfig<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) game: Game,
    pub(crate) worker_index: usize,
    pub(crate) admission: Arc<Mutex<CohortAdmission<Game::Predictor>>>,
    pub(crate) request_tx: SyncSender<InferenceRequest<Game>>,
    pub(crate) response_rx: Receiver<Result<Vec<InferenceResponse<Game>>, StreamError>>,
    pub(crate) snapshot_request_rx: Receiver<WorkerSnapshotRequest>,
    /// Batches and errors for the producer. A send blocks while the channel is full;
    /// the producer drops its receiver when it stops, which ends the send.
    pub(crate) output_tx: SyncSender<Result<WorkerReport<Game::Example>, StreamError>>,
    pub(crate) shutdown: Arc<AtomicBool>,
    pub(crate) game_capacity: usize,
    pub(crate) puct: Puct,
    pub(crate) leaf_parallelism: usize,
    pub(crate) visits_per_move: usize,
    pub(crate) root_noise: Option<RootNoise>,
    pub(crate) rng_seed: u64,
}

/// One self-play worker thread: its games, in-flight inference requests, and unreported output.
pub(crate) struct Worker<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) game: Game,
    pub(crate) worker_index: usize,
    admission: Arc<Mutex<CohortAdmission<Game::Predictor>>>,
    request_tx: SyncSender<InferenceRequest<Game>>,
    response_rx: Receiver<Result<Vec<InferenceResponse<Game>>, StreamError>>,
    snapshot_request_rx: Receiver<WorkerSnapshotRequest>,
    output_tx: SyncSender<Result<WorkerReport<Game::Example>, StreamError>>,
    shutdown: Arc<AtomicBool>,
    game_capacity: usize,
    puct: Puct,
    leaf_parallelism: usize,
    visits_per_move: usize,
    root_noise: Option<RootNoise>,
    request_capacity: usize,
    rng: StdRng,
    /// Game slots; `None` is an empty slot a new game can reuse.
    pub(crate) episodes: Vec<Option<Episode<Game>>>,
    pub(crate) next_episode_id: u64,
    pub(crate) restart_count: u64,
    active_game_count: usize,
    in_flight_requests: usize,
    completed_games: Vec<CompletedEpisode<Game::Example>>,
    move_searches: usize,
    metrics: EngineMetrics,
    next_progress_output: Instant,
}

impl<Game> Worker<Game>
where
    Game: SelfPlayGame,
{
    /// Create a worker with no games, or resume the games of `restored`, which reseeds the worker
    /// and counts one more restart.
    pub(crate) fn new(config: WorkerConfig<Game>, restored: Option<RestoredWorker<Game>>) -> Self {
        let WorkerConfig {
            game,
            worker_index,
            admission,
            request_tx,
            response_rx,
            snapshot_request_rx,
            output_tx,
            shutdown,
            game_capacity,
            puct,
            leaf_parallelism,
            visits_per_move,
            root_noise,
            rng_seed,
        } = config;

        let (rng, episodes, next_episode_id, restart_count) = match restored {
            Some(restored) => (
                StdRng::seed_from_u64(restored.restart_seed),
                restored.episodes.into_iter().map(Some).collect(),
                restored.next_episode_id,
                restored.restart_count.wrapping_add(1),
            ),
            None => (
                StdRng::seed_from_u64(rng_seed),
                Vec::new(),
                u64::from(rand::random::<u32>()) << 32,
                0,
            ),
        };

        Self {
            game,
            worker_index,
            admission,
            request_tx,
            response_rx,
            snapshot_request_rx,
            output_tx,
            shutdown,
            game_capacity,
            puct,
            leaf_parallelism,
            visits_per_move,
            root_noise,
            request_capacity: game_capacity.saturating_mul(leaf_parallelism),
            rng,
            active_game_count: episodes.len(),
            episodes,
            next_episode_id,
            restart_count,
            in_flight_requests: 0,
            completed_games: Vec::new(),
            move_searches: 0,
            metrics: EngineMetrics::default(),
            next_progress_output: Instant::now() + STREAM_WORKER_PROGRESS_INTERVAL,
        }
    }

    /// Search, play, and finish games until shutdown, reporting through the output channel.
    ///
    /// Each pass answers snapshot requests, applies ready predictions, plays finished
    /// searches, sends requests for ready games in priority order, reports output, and
    /// starts one game in an open slot when below capacity. Return an error if search fails.
    pub(crate) fn run(&mut self) -> Result<(), StreamError> {
        while !self.is_shutdown() {
            let mut made_progress = self.answer_snapshot_requests();
            made_progress |= self.drain_ready_predictions()? > 0;
            made_progress |= self.finish_ready_searches()? > 0;
            made_progress |= self.send_ready_requests()?;
            made_progress |= self.finish_ready_searches()? > 0;

            if self.should_report() {
                // The producer sets shutdown before it drops the receiver.
                if !self.report() {
                    return Ok(());
                }

                made_progress = true;
            }

            if !self.is_shutdown()
                && self.active_game_count < self.game_capacity
                && self.in_flight_requests < self.request_capacity
                && self.try_start_game()
            {
                continue;
            }

            if !made_progress {
                self.wait_for_predictions(STREAM_WORKER_IDLE_WAIT)?;
            }
        }

        Ok(())
    }

    fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Relaxed)
    }

    fn answer_snapshot_requests(&self) -> bool {
        let mut answered = false;

        while let Ok(request) = self.snapshot_request_rx.try_recv() {
            let _ignored = request.response_tx.send(self.snapshot());
            answered = true;
        }

        answered
    }

    /// Apply every prediction already received, without blocking. Return how many applied.
    ///
    /// A closed response channel before shutdown is an error: the predictor threads
    /// has stopped, so in-flight requests can never complete.
    fn drain_ready_predictions(&mut self) -> Result<usize, StreamError> {
        let mut applied: usize = 0;

        while !self.is_shutdown() {
            match self.response_rx.try_recv() {
                Ok(responses) => applied += self.apply_responses(responses)?,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return Err(self.inference_stopped_error()),
            }
        }

        Ok(applied)
    }

    /// Block up to `timeout` for one prediction batch and apply it. Return how many applied.
    ///
    /// An idle worker waits here instead of rescanning its games in a spin loop; a
    /// timeout returns 0 so the run loop can check shutdown, admission, and
    /// snapshot requests. A closed channel returns 0 after shutdown and an error
    /// before it.
    fn wait_for_predictions(&mut self, timeout: Duration) -> Result<usize, StreamError> {
        match self.response_rx.recv_timeout(timeout) {
            Ok(responses) => self.apply_responses(responses),
            Err(RecvTimeoutError::Timeout) => Ok(0),
            Err(RecvTimeoutError::Disconnected) if self.is_shutdown() => Ok(0),
            Err(RecvTimeoutError::Disconnected) => Err(self.inference_stopped_error()),
        }
    }

    fn inference_stopped_error(&self) -> StreamError {
        StreamError::InferenceStopped {
            in_flight: self.in_flight_requests,
        }
    }

    /// Apply one batch of predictions; stop early, dropping the rest, on shutdown.
    ///
    /// A failed batch cancels the pending leaves of every game, then returns its error.
    fn apply_responses(
        &mut self,
        responses: Result<Vec<InferenceResponse<Game>>, StreamError>,
    ) -> Result<usize, StreamError> {
        let responses = match responses {
            Ok(responses) => responses,
            Err(error) => {
                self.episodes
                    .iter_mut()
                    .flatten()
                    .for_each(|episode| episode.search.cancel_pending());

                return Err(error);
            }
        };

        let mut applied: usize = 0;

        for response in responses {
            if self.is_shutdown() {
                return Ok(applied);
            }

            let episode = self.episodes[response.episode_index]
                .as_mut()
                .expect("a slot with a request in flight holds its game");

            episode.apply_prediction(response, self.root_noise, &mut self.rng, &mut self.metrics);

            self.in_flight_requests -= 1;
            applied += 1;
        }

        Ok(applied)
    }

    /// Send `request`, applying predictions while the request channel is full.
    ///
    /// With no prediction ready, wait up to `STREAM_WORKER_IDLE_WAIT` for one
    /// instead of spinning, so a saturated predictor keeps its cores.
    ///
    /// At shutdown, drop the request: the run loop stops before it needs the answer.
    fn send_inference_request(
        &mut self,
        mut request: InferenceRequest<Game>,
    ) -> Result<(), StreamError> {
        loop {
            if self.is_shutdown() {
                return Ok(());
            }

            match self.request_tx.try_send(request) {
                Ok(()) => {
                    self.in_flight_requests += 1;

                    return Ok(());
                }
                Err(TrySendError::Full(returned_request)) => {
                    request = returned_request;

                    if self.drain_ready_predictions()? == 0 {
                        self.wait_for_predictions(STREAM_WORKER_IDLE_WAIT)?;
                    }
                }
                Err(TrySendError::Disconnected(_)) => return Err(self.inference_stopped_error()),
            }
        }
    }

    /// Return the indices of games that can send a request, highest priority first.
    fn ready_game_indices(&self) -> Vec<usize> {
        let mut ready: Vec<(usize, &Episode<Game>)> = self
            .episodes
            .iter()
            .enumerate()
            .filter_map(|(index, episode)| Some((index, episode.as_ref()?)))
            .filter(|(_, episode)| episode.is_ready(self.leaf_parallelism, self.visits_per_move))
            .collect();

        ready.sort_by(|(left_index, left), (right_index, right)| {
            left.cmp_priority(right)
                .then_with(|| left_index.cmp(right_index))
        });

        ready.into_iter().map(|(index, _)| index).collect()
    }

    /// Send root and leaf requests for ready games until the request capacity is used.
    fn send_ready_requests(&mut self) -> Result<bool, StreamError> {
        let mut sent = false;

        for episode_index in self.ready_game_indices() {
            if self.is_shutdown() || self.in_flight_requests >= self.request_capacity {
                break;
            }

            sent |= self.select_leaves(episode_index)?;
        }

        Ok(sent)
    }

    /// Select for one game until it waits on its root, reaches `leaf_parallelism`
    /// pending leaves, exhausts its visit budget, or the worker reaches its request
    /// capacity.
    ///
    /// Terminal leaves back up at once. Every other request waits until
    /// `Episode::apply_prediction` applies its prediction. Return whether
    /// anything was selected.
    fn select_leaves(&mut self, episode_index: usize) -> Result<bool, StreamError> {
        let mut selected = false;

        while !self.is_shutdown() && self.in_flight_requests < self.request_capacity {
            let episode = self.episodes[episode_index]
                .as_mut()
                .expect("only active episodes are selected");

            if !episode.is_ready(self.leaf_parallelism, self.visits_per_move) {
                break;
            }

            match episode
                .search
                .select(self.puct)
                .map_err(StreamError::game)?
            {
                Selected::BackedUp => self.metrics.visits_completed += 1,
                Selected::Request(leaf) => {
                    let request = episode.inference_request(self.worker_index, episode_index, leaf);
                    self.send_inference_request(request)?;
                }
                Selected::AwaitingRoot => break,
            }

            selected = true;
        }

        Ok(selected)
    }

    /// Play the chosen move for every game whose search is finished. Return how many moved.
    fn finish_ready_searches(&mut self) -> Result<usize, StreamError> {
        let mut completed_searches = 0;

        for episode_index in 0..self.episodes.len() {
            if self.is_shutdown() {
                break;
            }

            if self.episodes[episode_index]
                .as_ref()
                .is_some_and(|episode| episode.is_search_finished(self.visits_per_move))
            {
                self.finish_search(episode_index)?;
                completed_searches += 1;
            }
        }

        Ok(completed_searches)
    }

    /// Record the searched position, play the chosen action, and end or advance the game.
    ///
    /// A terminal or adjudicated position finishes the game and empties its slot.
    /// Otherwise the chosen child becomes the next root.
    fn finish_search(&mut self, episode_index: usize) -> Result<(), StreamError> {
        let episode = self.episodes[episode_index]
            .as_mut()
            .expect("only active episodes finish a search");

        let action = {
            let action_temperature = self
                .game
                .action_temperature(episode.move_index, episode.checkpoint.temperature_moves);

            let summary = episode.search.summarize(action_temperature, &mut self.rng);

            let policy_target =
                PolicyTarget::new(&summary.visit_counts, episode.search.root_legal_actions());

            // The value target is unknown until the game ends, so records wait here.
            episode.played_moves.push(MoveRecord {
                state: episode.search.state().clone(),
                action: summary.action,
                policy_target,
            });

            summary.action
        };

        let next_state = episode
            .search
            .state()
            .step(action)
            .map_err(StreamError::game)?;

        episode.move_index += 1;
        self.move_searches += 1;

        let adjudicated = !next_state.is_terminal()
            && self.game.should_adjudicate(&next_state, episode.move_index);

        if !next_state.is_terminal() && !adjudicated {
            episode.advance_to_next_move(
                &self.game,
                action,
                next_state,
                self.root_noise,
                &mut self.rng,
            );

            return Ok(());
        }

        let completed =
            episode.finalize_episode(&self.game, self.worker_index, next_state.terminal_value());

        self.completed_games.push(completed);
        self.end_game(episode_index);

        Ok(())
    }

    /// Empty a finished game's slot; `try_start_game` fills it once a cohort opens.
    fn end_game(&mut self, episode_index: usize) {
        lock_admission(&self.admission).finish_game();
        self.episodes[episode_index] = None;
        self.active_game_count -= 1;
    }

    /// Start a game pinned to `pinned`, a checkpoint and its predictor, with the next episode identifier.
    fn new_game(&mut self, pinned: (Checkpoint, Arc<Game::Predictor>)) -> Episode<Game> {
        let episode_id = self.next_episode_id;
        self.next_episode_id = self.next_episode_id.wrapping_add(1);

        Episode::new(
            &self.game,
            episode_id,
            self.game.initial_state(),
            Vec::new(),
            pinned,
        )
    }

    /// Start one game in an open slot, reusing an empty episode slot if one exists. Return whether a game started.
    fn try_start_game(&mut self) -> bool {
        let Some(pinned) = lock_admission(&self.admission).start_game() else {
            return false;
        };

        let episode = Some(self.new_game(pinned));

        match self.episodes.iter_mut().find(|slot| slot.is_none()) {
            Some(empty) => *empty = episode,
            None => self.episodes.push(episode),
        }

        self.active_game_count += 1;

        true
    }

    /// Report when a game completed, or once per interval when search made progress.
    fn should_report(&self) -> bool {
        let has_progress = self.move_searches > 0 || self.metrics.visits_completed > 0;

        !self.completed_games.is_empty()
            || (Instant::now() >= self.next_progress_output && has_progress)
    }

    /// Send completed games and counters, then reset them. Return whether the batch was sent.
    ///
    /// While the producer's channel is full, keep answering snapshot requests every
    /// `STREAM_WORKER_IDLE_WAIT`, so a snapshot never waits for the consumer to read
    /// more output. Give up at shutdown or when the producer has stopped.
    fn report(&mut self) -> bool {
        let mut output = Ok(WorkerReport {
            completed_games: std::mem::take(&mut self.completed_games),
            move_searches: std::mem::take(&mut self.move_searches),
            metrics: std::mem::take(&mut self.metrics),
        });

        self.next_progress_output = Instant::now() + STREAM_WORKER_PROGRESS_INTERVAL;

        loop {
            match self.output_tx.try_send(output) {
                Ok(()) => return true,
                Err(TrySendError::Disconnected(_)) => return false,
                Err(TrySendError::Full(_)) if self.is_shutdown() => return false,
                Err(TrySendError::Full(returned)) => {
                    output = returned;
                    self.answer_snapshot_requests();
                    thread::sleep(STREAM_WORKER_IDLE_WAIT);
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;

    use mcts::PolicyValuePrediction;
    use mcts::Puct;

    use super::Worker;
    use super::WorkerConfig;
    use super::WorkerReport;
    use crate::StreamError;
    use crate::admission::CohortAdmission;
    use crate::inference::InferenceRequest;
    use crate::inference::InferenceResponse;
    use crate::snapshot::WorkerSnapshotRequest;
    use crate::test_support::TestError;
    use crate::test_support::TestGame;
    use crate::test_support::TestPredictor;

    type TestAdmission = Arc<Mutex<CohortAdmission<i64>>>;

    /// An engine worker driven by hand, with the other ends of its channels.
    pub(crate) struct TestWorker {
        pub(crate) worker: Worker<TestGame>,
        pub(crate) request_rx: mpsc::Receiver<InferenceRequest<TestGame>>,
        _response_tx: mpsc::Sender<Result<Vec<InferenceResponse<TestGame>>, StreamError>>,
        _snapshot_request_tx: mpsc::Sender<WorkerSnapshotRequest>,
        _output_rx: mpsc::Receiver<Result<WorkerReport<(usize, f32)>, StreamError>>,
    }

    /// Return admission of checkpoint 0 (predictor tag 0, two temperature moves) with no active games.
    fn test_admission(capacity: usize, cohort_size: usize) -> TestAdmission {
        let mut admission = CohortAdmission::new(0, 0, 2);
        admission.configure(capacity, cohort_size, 0);

        Arc::new(Mutex::new(admission))
    }

    impl TestWorker {
        /// Create worker 0 with no games, a uniform predictor, and one leaf per game.
        pub(crate) fn new(admission: &TestAdmission, game_capacity: usize) -> Self {
            let (request_tx, request_rx) = std::sync::mpsc::sync_channel(16);
            let (response_tx, response_rx) = std::sync::mpsc::channel();
            let (snapshot_request_tx, snapshot_request_rx) = std::sync::mpsc::channel();
            let (output_tx, output_rx) = std::sync::mpsc::sync_channel(1);

            let config = WorkerConfig {
                game: TestGame {
                    predictor: TestPredictor::Uniform,
                },
                worker_index: 0,
                admission: Arc::clone(admission),
                request_tx,
                response_rx,
                snapshot_request_rx,
                output_tx,
                shutdown: Arc::new(AtomicBool::new(false)),
                game_capacity,
                puct: Puct::try_new(1.0).expect("a positive PUCT constant should be valid"),
                leaf_parallelism: 1,
                visits_per_move: 2,
                root_noise: None,
                rng_seed: 7,
            };

            Self {
                worker: Worker::new(config, None),
                request_rx,
                _response_tx: response_tx,
                _snapshot_request_tx: snapshot_request_tx,
                _output_rx: output_rx,
            }
        }

        /// Return the next request the worker sent; panic if it sent none.
        fn take_request(&self) -> InferenceRequest<TestGame> {
            self.request_rx
                .try_recv()
                .expect("the worker should have sent an inference request")
        }
    }

    /// Answer `request` with `prediction`.
    fn respond(
        request: InferenceRequest<TestGame>,
        prediction: PolicyValuePrediction<2>,
    ) -> InferenceResponse<TestGame> {
        InferenceResponse {
            episode_index: request.episode_index,
            leaf: request.leaf,
            state: request.state,
            prediction,
        }
    }

    fn uniform() -> PolicyValuePrediction<2> {
        PolicyValuePrediction {
            policy: [0.5, 0.5],
            value: 0.0,
        }
    }

    /// Return a worker with two slots and a cohort size of one, holding one game
    /// pinned to checkpoint 0 and one pinned to checkpoint 1.
    pub(crate) fn worker_with_two_cohorts() -> (TestAdmission, TestWorker) {
        let admission = test_admission(2, 1);
        let mut test = TestWorker::new(&admission, 2);
        assert!(test.worker.try_start_game());
        assert!(test.worker.try_start_game());
        assert!(!test.worker.try_start_game(), "the worker is at capacity");
        admission.lock().unwrap().set_latest(1, 1, 3);
        test.worker.end_game(1);

        assert!(
            test.worker.try_start_game(),
            "the empty slot opens as a cohort on checkpoint 1"
        );

        (admission, test)
    }

    #[test]
    fn games_keep_the_checkpoint_pinned_when_they_started() {
        let (_admission, mut test) = worker_with_two_cohorts();

        let pinned = |test: &TestWorker| {
            test.worker
                .episodes
                .iter()
                .flatten()
                .map(|episode| {
                    (
                        episode.checkpoint.generation,
                        episode.checkpoint.checkpoint_version,
                        *episode.predictor,
                        episode.checkpoint.temperature_moves,
                    )
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(
            pinned(&test),
            vec![(0, 0, 0, 2), (1, 1, 1, 3)],
            "the first episode keeps checkpoint 0 after checkpoint 1 is set"
        );

        test.worker.end_game(0);

        assert!(
            test.worker.episodes[0].is_none(),
            "a finished game empties its slot"
        );

        assert!(test.worker.try_start_game());

        assert_eq!(
            pinned(&test),
            vec![(1, 1, 1, 3), (1, 1, 1, 3)],
            "with no newer checkpoint, the next cohort reuses checkpoint 1"
        );
    }

    #[test]
    fn predictor_errors_cancel_the_pending_leaf() {
        let admission = test_admission(1, 0);
        let mut test = TestWorker::new(&admission, 1);
        assert!(test.worker.try_start_game());

        assert!(
            test.worker
                .send_ready_requests()
                .expect("requests should send")
        );

        let root_request = test.take_request();

        assert_eq!(
            test.worker
                .apply_responses(Ok(vec![respond(root_request, uniform())]))
                .expect("a root prediction should apply"),
            1
        );

        let root_virtual_visits = |test: &TestWorker| {
            test.worker.episodes[0]
                .as_ref()
                .map(|episode| &episode.search)
                .expect("the slot holds an episode")
                .root()
                .virtual_visits()
        };

        assert!(
            test.worker.episodes[0]
                .as_ref()
                .is_some_and(|episode| episode.search.is_expanded())
        );

        assert!(
            test.worker
                .send_ready_requests()
                .expect("requests should send")
        );

        test.take_request();
        assert_eq!(root_virtual_visits(&test), 1);

        let error = test
            .worker
            .apply_responses(Err(StreamError::game(TestError(
                "predictor failed".to_owned(),
            ))))
            .expect_err("a failed prediction should stop the worker");

        assert!(
            matches!(error, StreamError::Game(ref error) if error.to_string() == "predictor failed")
        );

        assert_eq!(
            root_virtual_visits(&test),
            0,
            "the failed leaf's virtual visit is removed"
        );

        let search = &test.worker.episodes[0]
            .as_ref()
            .expect("the slot holds an episode")
            .search;

        assert_eq!(search.pending_leaves(), 0);
        assert_eq!(search.visits_completed(), 0);
    }
}
