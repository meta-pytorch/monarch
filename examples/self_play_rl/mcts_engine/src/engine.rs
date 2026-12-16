/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The self-play engine: thread wiring, completed-game batches, checkpoints,
//! snapshots as bytes, and shutdown.

use std::collections::BTreeMap;
use std::future::Future;
use std::panic;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::mpsc::Sender;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

use crate::CaptureError;
use crate::CohortAdmission;
use crate::CompletedBatch;
use crate::EncodedSnapshot;
use crate::EngineProgress;
use crate::SelfPlayGame;
use crate::StartError;
use crate::StreamError;
use crate::StreamOutput;
use crate::error::join_thread;
use crate::inference::InferenceBatching;
use crate::inference::SharedInference;
use crate::lock;
use crate::output::StreamOutputReceiver;
use crate::output::forward_worker_output;
use crate::output::run_engine_thread;
use crate::settings::EngineSettings;
use crate::snapshot::EngineSnapshot;
use crate::snapshot::RestoredWorker;
use crate::snapshot::WorkerSnapshot;
use crate::snapshot::WorkerSnapshotRequest;
use crate::worker::Worker;
use crate::worker::WorkerConfig;

/// Longest wait for every worker to answer a snapshot request.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(120);

/// Engine-wide shutdown and the snapshot channel of each worker; clones control the same engine.
#[derive(Clone)]
pub(crate) struct EngineControl {
    shutdown: Arc<AtomicBool>,
    snapshot_request_txs: Vec<Sender<WorkerSnapshotRequest>>,
}

impl EngineControl {
    /// Ask every thread to stop. The producer then closes the output channel.
    pub(crate) fn shut_down(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }

    /// Return whether `shut_down` was called or the engine stopped on its own.
    fn is_shut_down(&self) -> bool {
        self.shutdown.load(Ordering::Relaxed)
    }

    /// Ask every worker for its active games and wait up to `timeout` in total.
    ///
    /// Workers answer between search passes, so the games of each worker are
    /// consistent, but workers are not paused together. Reject a stopped engine,
    /// a worker that has stopped, and a worker that does not answer in time.
    pub(crate) fn snapshot_workers(
        &self,
        timeout: Duration,
    ) -> Result<Vec<WorkerSnapshot>, CaptureError> {
        if self.is_shut_down() {
            return Err(CaptureError::Shutdown);
        }

        let response_rxs = self
            .snapshot_request_txs
            .iter()
            .enumerate()
            .map(|(worker_index, request_tx)| {
                let (response_tx, response_rx) = std::sync::mpsc::channel();

                request_tx
                    .send(WorkerSnapshotRequest { response_tx })
                    .map_err(|_| CaptureError::WorkerStopped { worker_index })?;

                Ok(response_rx)
            })
            .collect::<Result<Vec<_>, CaptureError>>()?;

        let deadline = Instant::now() + timeout;

        response_rxs
            .into_iter()
            .enumerate()
            .map(|(worker_index, response_rx)| {
                response_rx
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .map_err(|error| match error {
                        RecvTimeoutError::Timeout => CaptureError::Timeout {
                            worker_index,
                            timeout,
                        },
                        RecvTimeoutError::Disconnected => {
                            CaptureError::WorkerStopped { worker_index }
                        }
                    })
            })
            .collect()
    }
}

/// A running self-play engine that yields completed games in batches and snapshots its games.
///
/// Every method takes `&self`, so `close` may run in a thread while a
/// `next_batch` future is pending. Dropping the engine stops every thread
/// without joining them.
pub struct SelfPlayEngine<Predictor, Example> {
    /// Game slots and checkpoints.
    admission: Arc<Mutex<CohortAdmission<Predictor>>>,
    /// Shutdown and worker snapshots.
    control: EngineControl,
    /// Completed games and progress, chunked to at most 2,048 examples per output.
    /// Shared with running `next_batch` futures; dropped by `close` so the producer can stop.
    output_rx: Mutex<Option<Arc<tokio::sync::Mutex<StreamOutputReceiver<Example>>>>>,
    progress: Arc<Mutex<EngineProgress>>,
    /// Thread that forwards output, then joins the worker and predictor threads.
    producer: Mutex<Option<JoinHandle<()>>>,
}

impl<Predictor, Example> SelfPlayEngine<Predictor, Example>
where
    Predictor: Send + Sync + 'static,
    Example: Send + 'static,
{
    /// Start fresh games that search with `predictor` under `checkpoint_version`.
    ///
    /// Games play `temperature_moves` moves with temperature. Invalid settings
    /// return an error before any thread starts.
    pub fn start<Game>(
        game: Game,
        settings: EngineSettings,
        predictor: Predictor,
        checkpoint_version: i64,
        temperature_moves: usize,
    ) -> Result<Self, StartError>
    where
        Game: SelfPlayGame<Predictor = Predictor, Example = Example>,
    {
        settings.validate()?;
        let admission = CohortAdmission::new(predictor, checkpoint_version, temperature_moves);
        let workers = (0..settings.worker_threads.get()).map(|_| None).collect();

        Self::spawn(game, settings, admission, workers)
    }

    /// Resume the games of `snapshot` that still replay.
    ///
    /// Return None, and log why, when the snapshot cannot resume here: its bytes do
    /// not decode, its worker count differs from `settings.worker_threads`, its
    /// generations are inconsistent, or its current checkpoint has no predictor in
    /// `predictors`. A game whose version has no predictor, or that does not replay
    /// to a position that has not ended, is dropped and logged. Games started after
    /// the restore use `temperature_moves`; restored games keep their own. Invalid
    /// settings return an error before any thread starts.
    pub fn restore<Game>(
        game: Game,
        settings: EngineSettings,
        temperature_moves: usize,
        snapshot: &[u8],
        predictors: &BTreeMap<i64, Arc<Predictor>>,
    ) -> Result<Option<Self>, StartError>
    where
        Game: SelfPlayGame<Predictor = Predictor, Example = Example>,
    {
        settings.validate()?;

        let mut snapshot = match EngineSnapshot::decode(snapshot) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(%error, "ignoring unreadable self-play snapshot");

                return Ok(None);
            }
        };

        snapshot.checkpoint.temperature_moves = temperature_moves;

        let (admission, workers) =
            match snapshot.restore(&game, settings.worker_threads.get(), predictors) {
                Ok(restored) => restored,
                Err(error) => {
                    tracing::warn!(%error, "ignoring self-play snapshot");

                    return Ok(None);
                }
            };

        let workers = workers.into_iter().map(Some).collect();

        Self::spawn(game, settings, admission, workers).map(Some)
    }

    /// Size the engine for validated `settings`, configure admission, and start the
    /// predictor, worker, and producer threads.
    fn spawn<Game>(
        game: Game,
        settings: EngineSettings,
        mut admission: CohortAdmission<Predictor>,
        restored_workers: Vec<Option<RestoredWorker<Game>>>,
    ) -> Result<Self, StartError>
    where
        Game: SelfPlayGame<Predictor = Predictor, Example = Example>,
    {
        let prediction_worker_count = {
            let game_slots = settings.game_slots();

            let restored_active_games = restored_workers
                .iter()
                .flatten()
                .map(|worker| worker.episodes.len())
                .sum();

            admission.configure(
                game_slots,
                settings.checkpoint_game_cohort_size,
                restored_active_games,
            );

            game_slots
                .saturating_mul(settings.leaf_parallelism.get())
                .saturating_div(settings.inference_batch_size.get())
                .saturating_sub(1)
                .clamp(1, Game::MAX_IN_FLIGHT_PREDICTIONS)
        };

        let admission = Arc::new(Mutex::new(admission));
        let shutdown = Arc::new(AtomicBool::new(false));

        let (worker_output_tx, worker_output_rx) =
            std::sync::mpsc::sync_channel(settings.worker_threads.get());

        let (predictor_handles, request_tx, response_rxs, inference_metrics_rx) = {
            let (request_tx, request_rx) =
                std::sync::mpsc::sync_channel(settings.inference_queue_capacity.get());

            let (response_txs, response_rxs): (Vec<_>, Vec<_>) = (0..settings.worker_threads.get())
                .map(|_| std::sync::mpsc::channel())
                .unzip();

            let (inference_metrics_tx, inference_metrics_rx) = std::sync::mpsc::channel();

            let inference = Arc::new(SharedInference::new(
                request_rx,
                response_txs,
                inference_metrics_tx,
                InferenceBatching {
                    batch_size: settings.inference_batch_size.get(),
                    batch_timeout: settings.inference_batch_timeout,
                },
            ));

            let predictor_handles: Vec<_> = (0..prediction_worker_count)
                .map(|predictor_index| {
                    let game = game.clone();
                    let inference = Arc::clone(&inference);
                    let shutdown = Arc::clone(&shutdown);
                    let output_tx = worker_output_tx.clone();

                    thread::Builder::new()
                        .name(format!("mcts-predictor-{predictor_index}"))
                        .spawn(move || {
                            run_engine_thread(
                                || {
                                    inference.run_predictor(&game, &shutdown);

                                    Ok(())
                                },
                                &output_tx,
                                &shutdown,
                            );
                        })
                        .expect("failed to spawn mcts predictor thread")
                })
                .collect();

            (
                predictor_handles,
                request_tx,
                response_rxs,
                inference_metrics_rx,
            )
        };

        let (worker_handles, snapshot_request_txs) = {
            let (snapshot_request_txs, snapshot_request_rxs): (Vec<_>, Vec<_>) =
                (0..settings.worker_threads.get())
                    .map(|_| std::sync::mpsc::channel())
                    .unzip();

            let worker_handles: Vec<_> = response_rxs
                .into_iter()
                .zip(snapshot_request_rxs)
                .zip(restored_workers)
                .enumerate()
                .map(
                    |(worker_index, ((response_rx, snapshot_request_rx), restored))| {
                        let config = WorkerConfig {
                            game: game.clone(),
                            worker_index,
                            admission: Arc::clone(&admission),
                            request_tx: request_tx.clone(),
                            response_rx,
                            snapshot_request_rx,
                            output_tx: worker_output_tx.clone(),
                            shutdown: Arc::clone(&shutdown),
                            game_capacity: settings.max_active_games_per_worker.get(),
                            puct: settings.puct,
                            leaf_parallelism: settings.leaf_parallelism.get(),
                            visits_per_move: settings.visits_per_move.get(),
                            root_noise: settings.root_noise,
                            rng_seed: settings.rng_seed
                                ^ ((worker_index as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
                        };

                        let output_tx = worker_output_tx.clone();
                        let shutdown = Arc::clone(&shutdown);

                        thread::Builder::new()
                            .name(format!("mcts-worker-{worker_index}"))
                            .spawn(move || {
                                // The worker outlives `run_engine_thread`, so its request
                                // channel closes only after it has reported why it stopped.
                                let mut worker = None;

                                run_engine_thread(
                                    || worker.insert(Worker::new(config, restored)).run(),
                                    &output_tx,
                                    &shutdown,
                                );
                            })
                            .expect("failed to spawn mcts self-play worker thread")
                    },
                )
                .collect();

            drop(request_tx);
            drop(worker_output_tx);

            (worker_handles, snapshot_request_txs)
        };

        let (producer, output_rx) = {
            let (output_tx, output_rx) = tokio::sync::mpsc::channel(1);

            let producer = {
                let shutdown = Arc::clone(&shutdown);

                thread::Builder::new()
                    .name("mcts-producer".to_owned())
                    .spawn(move || {
                        forward_worker_output(
                            &worker_output_rx,
                            &inference_metrics_rx,
                            &output_tx,
                            &shutdown,
                        );

                        shutdown.store(true, Ordering::Relaxed);
                        // Unblock workers that wait to send a batch nobody will forward.
                        drop(worker_output_rx);

                        for handle in worker_handles.into_iter().chain(predictor_handles) {
                            if let Err(error) = join_thread(handle) {
                                tracing::error!(%error, "mcts self-play engine thread stopped");
                            }
                        }
                    })
                    .expect("failed to spawn mcts producer thread")
            };

            (producer, output_rx)
        };

        Ok(Self {
            admission,
            control: EngineControl {
                shutdown,
                snapshot_request_txs,
            },
            output_rx: Mutex::new(Some(Arc::new(tokio::sync::Mutex::new(output_rx)))),
            progress: Arc::default(),
            producer: Mutex::new(Some(producer)),
        })
    }

    /// Keep a predictor and its temperature moves for the next cohort of games.
    ///
    /// The next cohort starts on the newest checkpoint set before it opens, and a
    /// checkpoint that no cohort uses is dropped. Running games keep their own.
    pub fn set_checkpoint(
        &self,
        predictor: Predictor,
        checkpoint_version: i64,
        temperature_moves: usize,
    ) {
        lock(&self.admission).set_latest(predictor, checkpoint_version, temperature_moves);
    }

    /// Return the version of the newest cohort's checkpoint, which new games start on.
    pub fn checkpoint_version(&self) -> i64 {
        lock(&self.admission).checkpoint().checkpoint_version
    }

    /// Capture every worker's games and the current checkpoint, encoded for `restore`.
    ///
    /// A capture never stops the engine. Blocks until every worker answers.
    pub fn snapshot(&self) -> Result<EncodedSnapshot, CaptureError> {
        let workers = self.control.snapshot_workers(SNAPSHOT_TIMEOUT)?;
        let checkpoint = lock(&self.admission).checkpoint();

        Ok(EngineSnapshot {
            checkpoint,
            workers,
        }
        .encode())
    }

    /// Return and reset the progress since the last completed batch or call.
    pub fn take_progress(&self) -> EngineProgress {
        std::mem::take(&mut *lock(&self.progress))
    }

    /// Return a future of the next completed batch, or None once the engine has closed.
    ///
    /// Outputs without completed games only add to the progress. Concurrent
    /// futures receive batches in order. An engine failure returns its error.
    pub fn next_batch(
        &self,
    ) -> impl Future<Output = Result<Option<CompletedBatch<Example>>, StreamError>> + Send + 'static
    {
        let output_rx = lock(&self.output_rx).clone();
        let progress = Arc::clone(&self.progress);

        async move {
            let Some(output_rx) = output_rx else {
                return Ok(None);
            };

            let mut output_rx = output_rx.lock().await;

            loop {
                let Some(output) = output_rx.recv().await else {
                    return Ok(None);
                };

                let StreamOutput {
                    completed_games,
                    move_searches,
                    metrics,
                } = output?;

                let mut pending = lock(&progress);
                pending.move_searches += move_searches;
                pending.metrics.combine(metrics);

                if completed_games.is_empty() {
                    continue;
                }

                return Ok(Some(CompletedBatch {
                    games: completed_games,
                    progress: std::mem::take(&mut *pending),
                }));
            }
        }
    }

    /// Stop every thread and wait for them; resume the producer's panic, if any.
    pub fn close(&self) {
        if let Some(payload) = self.stop().and_then(|producer| producer.join().err()) {
            panic::resume_unwind(payload);
        }
    }
}

impl<Predictor, Example> SelfPlayEngine<Predictor, Example> {
    /// Stop every thread and return the producer to join.
    ///
    /// The producer blocks while the output channel is full, so the receiver is
    /// dropped before anyone joins it.
    fn stop(&self) -> Option<JoinHandle<()>> {
        self.control.shut_down();
        lock(&self.output_rx).take();

        lock(&self.producer).take()
    }
}

impl<Predictor, Example> Drop for SelfPlayEngine<Predictor, Example> {
    /// Stop every thread without joining them.
    fn drop(&mut self) {
        let _detached = self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::SelfPlayEngine;
    use crate::StreamError;
    use crate::StreamOutput;
    use crate::lock;
    use crate::settings::EngineSettings;
    use crate::settings::test_settings;
    use crate::test_support::TestGame;
    use crate::test_support::TestPredictor;

    /// A running test engine with one worker, one game, and two visits per move.
    struct TestEngine(SelfPlayEngine<i64, (usize, f32)>);

    impl TestEngine {
        fn settings() -> EngineSettings {
            test_settings(1, 0, 1, 1)
        }

        fn start(predictor: TestPredictor) -> Self {
            Self(
                SelfPlayEngine::start(TestGame { predictor }, Self::settings(), 0, 0, 0)
                    .expect("valid settings should start an engine"),
            )
        }

        /// Return the first error, or the first output with a completed game.
        fn next_event(&mut self) -> Result<StreamOutput<(usize, f32)>, StreamError> {
            let output_rx = lock(&self.0.output_rx)
                .clone()
                .expect("the engine should be open");

            let mut output_rx = output_rx.blocking_lock();

            loop {
                let output = output_rx
                    .blocking_recv()
                    .expect("the engine should report a game or an error before it closes")?;

                if !output.completed_games.is_empty() {
                    return Ok(output);
                }
            }
        }

        fn close(self) {
            self.0.close();
        }
    }

    #[test]
    fn predictor_errors_stop_the_engine() {
        let mut engine = TestEngine::start(TestPredictor::Fail);

        let error = engine
            .next_event()
            .err()
            .expect("a failing predictor should stop the engine");

        let StreamError::ThreadFailed { thread, source } = error else {
            panic!("expected a worker failure, got {error}");
        };

        assert_eq!(thread, "mcts-worker-0");

        assert!(
            matches!(*source, StreamError::Game(ref error) if error.to_string() == "test predictor failed"),
            "the game's error reaches the consumer, got {source}"
        );

        engine.close();
    }

    #[test]
    fn worker_panics_stop_the_engine() {
        let mut engine = TestEngine::start(TestPredictor::PanicOnExample);

        let error = engine
            .next_event()
            .err()
            .expect("a panicking worker should stop the engine");

        assert!(
            matches!(
                error,
                StreamError::Panicked { ref thread, ref message }
                    if thread == "mcts-worker-0" && message == "test example panicked"
            ),
            "the worker's panic reaches the consumer, got {error}"
        );

        engine.close();
    }
}
