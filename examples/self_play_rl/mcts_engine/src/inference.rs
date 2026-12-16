/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Inference request queues, batched by predictor generation.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;
use std::time::Instant;

use mcts::LeafId;

use crate::SelfPlayGame;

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
    use super::InferenceRequest;
    use crate::test_support::TestGame;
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
}
