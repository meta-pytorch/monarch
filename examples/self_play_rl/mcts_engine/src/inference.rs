/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Inference request batching, predictor threads, and response routing.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::mpsc::Sender;
use std::time::Duration;
use std::time::Instant;

use mcts::LeafId;

use crate::EngineMetrics;
use crate::SelfPlayGame;
use crate::StreamError;

/// How predictor threads form batches.
pub(crate) struct InferenceBatching {
    /// Positions per predictor call when enough requests are queued.
    pub(crate) batch_size: usize,
    /// Longest wait for another request while filling a batch.
    pub(crate) batch_timeout: Duration,
}

/// The worker, game slot, and leaf that a prediction goes back to.
struct ResponseRoute {
    worker_index: usize,
    episode_index: usize,
    leaf: LeafId,
}

pub(crate) struct InferenceRequest<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) worker_index: usize,
    pub(crate) episode_index: usize,
    pub(crate) leaf: LeafId,
    /// The game's `Checkpoint::generation`; a batch holds requests of one generation.
    pub(crate) predictor_generation: usize,
    pub(crate) predictor: Arc<Game::Predictor>,
    pub(crate) state: Game::State,
}

struct InferenceBatch<Game>
where
    Game: SelfPlayGame,
{
    predictor: Arc<Game::Predictor>,
    states: Vec<Game::State>,
    routes: Vec<ResponseRoute>,
}

impl<Game> InferenceBatch<Game>
where
    Game: SelfPlayGame,
{
    /// Split same-generation requests into one predictor handle, states, and response routes.
    ///
    /// Panics if `requests` is empty.
    fn new(requests: Vec<InferenceRequest<Game>>) -> Self {
        let predictor = requests
            .first()
            .map(|request| Arc::clone(&request.predictor))
            .expect("inference batch must contain at least one request");

        let (states, routes) = requests
            .into_iter()
            .map(|request| {
                let route = ResponseRoute {
                    worker_index: request.worker_index,
                    episode_index: request.episode_index,
                    leaf: request.leaf,
                };

                (request.state, route)
            })
            .unzip();

        Self {
            predictor,
            states,
            routes,
        }
    }
}

struct GenerationRequestQueues<Game>
where
    Game: SelfPlayGame,
{
    request_rx: Receiver<InferenceRequest<Game>>,
    queues: BTreeMap<usize, VecDeque<InferenceRequest<Game>>>,
}

impl<Game> GenerationRequestQueues<Game>
where
    Game: SelfPlayGame,
{
    /// Queue requests from `request_rx`, starting with none.
    fn new(request_rx: Receiver<InferenceRequest<Game>>) -> Self {
        Self {
            request_rx,
            queues: BTreeMap::new(),
        }
    }

    fn push(&mut self, request: InferenceRequest<Game>) {
        self.queues
            .entry(request.predictor_generation)
            .or_default()
            .push_back(request);
    }

    fn is_empty(&self) -> bool {
        self.queues.is_empty()
    }

    fn oldest_generation(&self) -> Option<usize> {
        self.queues.keys().next().copied()
    }

    fn has_full_batch(&self, inference_batch_size: usize) -> bool {
        self.queues
            .values()
            .any(|requests| requests.len() >= inference_batch_size)
    }

    /// Receive requests, then return one batch from the oldest generation.
    ///
    /// With nothing queued, this first blocks for one request. It then fills until
    /// some generation holds `inference_batch_size` requests or no request arrives
    /// within `inference_batch_timeout`. The batch comes from the oldest generation,
    /// not necessarily the full one, so old predictors drain first. Return None on
    /// shutdown, or once every request sender is gone and nothing is queued.
    fn fill_batch(
        &mut self,
        inference_batch_size: usize,
        inference_batch_timeout: Duration,
        shutdown: &AtomicBool,
    ) -> Option<CollectedInferenceRequests<Game>> {
        let first_request_wait_start = Instant::now();

        if self.is_empty() {
            let request = self.request_rx.recv().ok()?;
            self.push(request);
        }

        let first_request_wait_time_us = duration_us(first_request_wait_start.elapsed());
        let batch_fill_start = Instant::now();

        while !self.has_full_batch(inference_batch_size) {
            if shutdown.load(Ordering::Relaxed) {
                return None;
            }

            match self.request_rx.recv_timeout(inference_batch_timeout) {
                Ok(request) => self.push(request),
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
            }
        }

        let batch_fill_time_us = duration_us(batch_fill_start.elapsed());

        let batch_generation = self
            .oldest_generation()
            .expect("fill_batch queues a request before it fills");

        Some(CollectedInferenceRequests {
            requests: self.pop_batch(batch_generation, inference_batch_size),
            first_request_wait_time_us,
            batch_fill_time_us,
        })
    }

    fn pop_batch(
        &mut self,
        generation: usize,
        inference_batch_size: usize,
    ) -> Vec<InferenceRequest<Game>> {
        let Some(queue) = self.queues.get_mut(&generation) else {
            return Vec::new();
        };

        let mut requests = Vec::with_capacity(inference_batch_size.min(queue.len()));

        while requests.len() < inference_batch_size {
            let Some(request) = queue.pop_front() else {
                break;
            };

            requests.push(request);
        }

        if queue.is_empty() {
            self.queues.remove(&generation);
        }

        requests
    }
}

pub(crate) struct InferenceResponse<Game>
where
    Game: SelfPlayGame,
{
    pub(crate) episode_index: usize,
    pub(crate) leaf: LeafId,
    pub(crate) state: Game::State,
    pub(crate) prediction: Game::Prediction,
}

fn duration_us(duration: Duration) -> usize {
    duration.as_micros().try_into().unwrap_or(usize::MAX)
}

struct CollectedInferenceRequests<Game>
where
    Game: SelfPlayGame,
{
    requests: Vec<InferenceRequest<Game>>,
    first_request_wait_time_us: usize,
    batch_fill_time_us: usize,
}

fn send_inference_responses<Game>(
    routes: Vec<ResponseRoute>,
    states: Vec<Game::State>,
    predictions: Result<Vec<Game::Prediction>, StreamError>,
    response_txs: &[Sender<Result<Vec<InferenceResponse<Game>>, StreamError>>],
) where
    Game: SelfPlayGame,
{
    let predictions = match predictions {
        Ok(predictions) => predictions,
        Err(error) => {
            let failed_workers: BTreeSet<usize> =
                routes.iter().map(|route| route.worker_index).collect();

            for response_tx in failed_workers
                .into_iter()
                .filter_map(|worker_index| response_txs.get(worker_index))
            {
                let _ignored = response_tx.send(Err(error.clone()));
            }

            return;
        }
    };

    assert_eq!(
        predictions.len(),
        routes.len(),
        "SelfPlayGame::predict_batch returns one prediction per state"
    );

    let mut responses_by_worker: Vec<Vec<InferenceResponse<Game>>> =
        (0..response_txs.len()).map(|_| Vec::new()).collect();

    for ((route, state), prediction) in routes.into_iter().zip(states).zip(predictions) {
        if let Some(worker_responses) = responses_by_worker.get_mut(route.worker_index) {
            worker_responses.push(InferenceResponse {
                episode_index: route.episode_index,
                leaf: route.leaf,
                state,
                prediction,
            });
        }
    }

    for (response_tx, responses) in response_txs.iter().zip(responses_by_worker) {
        if !responses.is_empty() {
            let _ignored = response_tx.send(Ok(responses));
        }
    }
}

/// What every predictor thread shares: the request queues, where predictions go, and how batches form.
pub(crate) struct SharedInference<Game>
where
    Game: SelfPlayGame,
{
    queues: Mutex<GenerationRequestQueues<Game>>,
    response_txs: Vec<Sender<Result<Vec<InferenceResponse<Game>>, StreamError>>>,
    metrics_tx: Sender<EngineMetrics>,
    batching: InferenceBatching,
}

impl<Game> SharedInference<Game>
where
    Game: SelfPlayGame,
{
    /// Share `request_rx` among predictor threads; worker `i` gets its predictions on `response_txs[i]`.
    pub(crate) fn new(
        request_rx: Receiver<InferenceRequest<Game>>,
        response_txs: Vec<Sender<Result<Vec<InferenceResponse<Game>>, StreamError>>>,
        metrics_tx: Sender<EngineMetrics>,
        batching: InferenceBatching,
    ) -> Self {
        Self {
            queues: Mutex::new(GenerationRequestQueues::new(request_rx)),
            response_txs,
            metrics_tx,
            batching,
        }
    }

    /// Run one predictor thread: fill a batch, predict it with `game`, and route each prediction back.
    ///
    /// One predictor thread at a time holds the queues and fills a batch, while
    /// the others run their batches. A predictor error fails every request in its
    /// batch. Return at shutdown, once every request sender is gone and nothing
    /// is queued, or after another predictor thread panicked while filling.
    pub(crate) fn run_predictor(&self, game: &Game, shutdown: &AtomicBool) {
        loop {
            let collected = {
                let Ok(mut queues) = self.queues.lock() else {
                    return;
                };

                queues.fill_batch(
                    self.batching.batch_size,
                    self.batching.batch_timeout,
                    shutdown,
                )
            };

            let Some(collected) = collected else {
                return;
            };

            let mut metrics = EngineMetrics {
                inference_batches: 1,
                inference_items: collected.requests.len(),
                first_request_wait_time_us: collected.first_request_wait_time_us,
                batch_fill_time_us: collected.batch_fill_time_us,
                ..EngineMetrics::default()
            };

            let batch = InferenceBatch::new(collected.requests);
            let predictor_start = Instant::now();

            let predictions = game
                .predict_batch(batch.predictor.as_ref(), &batch.states)
                .map_err(StreamError::game);

            metrics.predictor_time_us = duration_us(predictor_start.elapsed());

            send_inference_responses(batch.routes, batch.states, predictions, &self.response_txs);
            let _ignored = self.metrics_tx.send(metrics);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::time::Duration;

    use mcts::Puct;
    use mcts::SearchTree;
    use mcts::Selected;

    use super::GenerationRequestQueues;
    use super::InferenceBatching;
    use super::InferenceRequest;
    use super::InferenceResponse;
    use super::SharedInference;
    use crate::StreamError;
    use crate::test_support::TestGame;
    use crate::test_support::TestPredictor;
    use crate::test_support::TestState;

    /// A request for game `episode_index` of `worker_index`, pinned to predictor `generation`.
    ///
    /// The leaf is a fresh tree's root request; the loop routes by worker and game only.
    fn request(
        worker_index: usize,
        episode_index: usize,
        generation: usize,
    ) -> InferenceRequest<TestGame> {
        let mut tree = SearchTree::new(TestState { moves: 0 }, vec![0, 1]);
        let puct = Puct::try_new(1.0).expect("a positive PUCT constant should be valid");

        let Ok(Selected::Request(root)) = tree.select(puct) else {
            panic!("an unexpanded root should request its prediction");
        };

        InferenceRequest {
            worker_index,
            episode_index,
            leaf: root.id,
            predictor_generation: generation,
            predictor: Arc::new(generation as i64),
            state: root.state,
        }
    }

    #[test]
    fn batches_hold_one_generation_and_drain_the_oldest_first() {
        let (request_tx, request_rx) = mpsc::sync_channel(4);

        for (episode_index, generation) in [(0, 1), (1, 0), (2, 1)] {
            request_tx
                .send(request(0, episode_index, generation))
                .expect("the queue has room");
        }

        drop(request_tx);

        let mut queues = GenerationRequestQueues::<TestGame>::new(request_rx);
        let shutdown = AtomicBool::new(false);

        let mut fill = || {
            queues
                .fill_batch(2, Duration::from_millis(1), &shutdown)
                .map(|collected| {
                    collected
                        .requests
                        .iter()
                        .map(|request| (request.predictor_generation, request.episode_index))
                        .collect::<Vec<_>>()
                })
        };

        assert_eq!(
            fill(),
            Some(vec![(0, 1)]),
            "generation 1 fills the batch, but generation 0 is older and goes first"
        );

        assert_eq!(fill(), Some(vec![(1, 0), (1, 2)]));
    }

    /// Run one predictor thread over three queued requests from two workers and return the messages each worker gets.
    fn run_predictor(
        predictor: TestPredictor,
    ) -> [Vec<Result<Vec<InferenceResponse<TestGame>>, StreamError>>; 2] {
        let (request_tx, request_rx) = mpsc::sync_channel(4);

        for (worker_index, episode_index) in [(0, 0), (1, 0), (0, 1)] {
            request_tx
                .send(request(worker_index, episode_index, 0))
                .expect("the queue has room");
        }

        drop(request_tx);

        let (response_txs, response_rxs): (Vec<_>, Vec<_>) =
            (0..2).map(|_| mpsc::channel()).unzip();

        let (metrics_tx, metrics_rx) = mpsc::channel();

        let inference = SharedInference::new(
            request_rx,
            response_txs,
            metrics_tx,
            InferenceBatching {
                batch_size: 4,
                batch_timeout: Duration::from_millis(1),
            },
        );

        inference.run_predictor(&TestGame { predictor }, &AtomicBool::new(false));

        let metrics = metrics_rx.try_iter().collect::<Vec<_>>();
        assert_eq!(metrics.len(), 1, "the three requests form one batch");
        assert_eq!(metrics[0].inference_items, 3);

        let [first, second]: [_; 2] = response_rxs
            .try_into()
            .unwrap_or_else(|_| panic!("the test has two workers"));

        [first, second].map(|response_rx| response_rx.try_iter().collect())
    }

    #[test]
    fn predictions_return_to_the_requesting_worker() {
        let [first, second] = run_predictor(TestPredictor::Uniform);

        let routed = |messages: Vec<Result<Vec<InferenceResponse<TestGame>>, StreamError>>| {
            messages
                .into_iter()
                .flat_map(|message| message.expect("the uniform predictor should succeed"))
                .map(|response| response.episode_index)
                .collect::<Vec<_>>()
        };

        assert_eq!(routed(first), vec![0, 1]);
        assert_eq!(routed(second), vec![0]);
    }

    #[test]
    fn predictor_errors_reach_every_worker_in_the_batch() {
        for messages in run_predictor(TestPredictor::Fail) {
            assert!(
                matches!(
                    messages.as_slice(),
                    [Err(StreamError::Game(error))] if error.to_string() == "test predictor failed"
                ),
                "each worker with a request in the batch gets the error once"
            );
        }
    }
}
