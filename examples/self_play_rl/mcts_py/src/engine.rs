/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The `SelfPlayEngine` Python class every game shares, and the `MctsConfig`
//! settings it reads.
//!
//! The class wraps `mcts_engine::SelfPlayEngine`: it converts Python arguments,
//! releases the GIL around blocking calls, and returns plain tuples.
//! `mcts_py/engine.py` wraps the class and turns the tuples into dataclasses.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mcts::Puct;
use mcts_engine::CompletedBatch;
use mcts_engine::CompletedEpisode;
use mcts_engine::EncodedSnapshot;
use mcts_engine::EngineMetrics;
use mcts_engine::EngineProgress;
use mcts_engine::EngineSettings;
use mcts_engine::RootNoise;
use mcts_engine::SelfPlayGame;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::TrainingExample;
use crate::error::Error;
use crate::positive;

/// `(visits_completed, inference_batches, inference_items, first_request_wait_time_us,
/// batch_fill_time_us, predictor_time_us)`, in `MCTSBatchStats` field order.
type StatsTuple = (usize, usize, usize, usize, usize, usize);

/// `(sample_count, board_len, policy_len, boards, to_plays, policies, outcomes,
/// worker_index, episode_id)` for one finished game, in the `PackedTrainingBatch`
/// layout: int8 boards and players, native-endian float32 policies and outcomes.
type GameTuple = (
    usize,
    usize,
    usize,
    Py<PyBytes>,
    Py<PyBytes>,
    Py<PyBytes>,
    Py<PyBytes>,
    usize,
    u64,
);

/// Search, batching, and noise settings read by attribute from a Python `MCTSConfig`.
#[derive(FromPyObject)]
pub struct MctsConfig {
    visits_per_move: usize,
    c_puct: f32,
    leaf_parallelism: usize,
    temperature_moves: usize,
    dirichlet_alpha: f64,
    dirichlet_epsilon: f32,
    worker_threads: usize,
    inference_batch_size: usize,
    inference_batch_timeout_us: u64,
    #[pyo3(attribute("resolved_inference_queue_capacity"))]
    inference_queue_capacity: usize,
    max_active_games_per_worker: usize,
    checkpoint_game_cohort_size: usize,
}

impl MctsConfig {
    /// Return the engine settings, with Dirichlet root noise when `add_root_noise` is set.
    fn settings(&self, rng_seed: u64, add_root_noise: bool) -> Result<EngineSettings, Error> {
        Ok(EngineSettings {
            puct: Puct::try_new(self.c_puct).map_err(|error| Error::InvalidArgument(error.0))?,
            leaf_parallelism: positive("leaf_parallelism", self.leaf_parallelism)?,
            visits_per_move: positive("visits_per_move", self.visits_per_move)?,
            root_noise: add_root_noise.then_some(RootNoise {
                alpha: self.dirichlet_alpha,
                epsilon: self.dirichlet_epsilon,
            }),
            rng_seed,
            worker_threads: positive("worker_threads", self.worker_threads)?,
            inference_batch_size: positive("inference_batch_size", self.inference_batch_size)?,
            inference_batch_timeout: Duration::from_micros(self.inference_batch_timeout_us),
            inference_queue_capacity: positive(
                "inference_queue_capacity",
                self.inference_queue_capacity,
            )?,
            max_active_games_per_worker: positive(
                "max_active_games_per_worker",
                self.max_active_games_per_worker,
            )?,
            checkpoint_game_cohort_size: self.checkpoint_game_cohort_size,
        })
    }
}

/// A running self-play engine that yields completed games from native worker threads.
///
/// Games build it with `SelfPlayEngine::start` or `SelfPlayEngine::restore`.
/// `mcts_py.engine.SelfPlayEngine` wraps it for Python callers.
///
/// Every method takes `&self`, so `close` may run in a thread while a
/// `next_batch` future is pending.
#[pyclass(frozen)]
pub struct SelfPlayEngine(mcts_engine::SelfPlayEngine<Py<PyAny>, TrainingExample>);

impl SelfPlayEngine {
    /// Start fresh games that search with `predictor` under `checkpoint_version`.
    ///
    /// Invalid settings raise here.
    pub fn start<Game>(
        game: Game,
        config: &MctsConfig,
        predictor: Py<PyAny>,
        checkpoint_version: i64,
        rng_seed: u64,
        add_root_noise: bool,
    ) -> Result<Self, Error>
    where
        Game: SelfPlayGame<Predictor = Py<PyAny>, Example = TrainingExample>,
    {
        ensure_callable(&predictor)?;

        Ok(Self(mcts_engine::SelfPlayEngine::start(
            game,
            config.settings(rng_seed, add_root_noise)?,
            predictor,
            checkpoint_version,
            config.temperature_moves,
        )?))
    }

    /// Resume the games of `snapshot` with root noise, or return None when it cannot resume here.
    ///
    /// `predictors` maps checkpoint versions to predictors. Games pinned to a version
    /// without one, and games that do not replay, are dropped. See
    /// `mcts_engine::SelfPlayEngine::restore` for when the snapshot cannot resume.
    /// Every game searches `config`'s visits per move, and games started after the
    /// restore use `config`'s temperature moves. Invalid settings raise.
    pub fn restore<Game>(
        game: Game,
        config: &MctsConfig,
        snapshot: &[u8],
        predictors: BTreeMap<i64, Py<PyAny>>,
    ) -> Result<Option<Self>, Error>
    where
        Game: SelfPlayGame<Predictor = Py<PyAny>, Example = TrainingExample>,
    {
        predictors.values().try_for_each(ensure_callable)?;

        let predictors = predictors
            .into_iter()
            .map(|(version, predictor)| (version, Arc::new(predictor)))
            .collect();

        // Every worker resumes from its snapshot seed, so the base seed is unused.
        Ok(mcts_engine::SelfPlayEngine::restore(
            game,
            config.settings(0, true)?,
            config.temperature_moves,
            snapshot,
            &predictors,
        )?
        .map(Self))
    }
}

#[pymethods]
impl SelfPlayEngine {
    /// Keep a predictor and its temperature moves for the next cohort of games.
    ///
    /// See `mcts_engine::SelfPlayEngine::set_checkpoint`.
    fn set_checkpoint(
        &self,
        predictor: Py<PyAny>,
        checkpoint_version: i64,
        temperature_moves: usize,
    ) -> Result<(), Error> {
        ensure_callable(&predictor)?;

        self.0
            .set_checkpoint(predictor, checkpoint_version, temperature_moves);

        Ok(())
    }

    /// The version of the newest cohort's checkpoint, which new games start on.
    #[getter]
    fn checkpoint_version(&self) -> i64 {
        self.0.checkpoint_version()
    }

    /// Capture every worker's games without the GIL, as `(bytes, checkpoint_versions)`.
    ///
    /// The bytes are what `restore` resumes; the versions are every checkpoint a
    /// restore needs a predictor for. A capture never stops the engine. A failed
    /// capture raises `RuntimeError`.
    fn snapshot<'py>(&self, py: Python<'py>) -> Result<(Bound<'py, PyBytes>, Vec<i64>), Error> {
        let EncodedSnapshot {
            bytes,
            checkpoint_versions,
        } = py.detach(|| self.0.snapshot())?;

        Ok((
            PyBytes::new(py, &bytes),
            checkpoint_versions.into_iter().collect(),
        ))
    }

    /// Return and reset the move searches and stats since the last completed batch or call.
    fn take_progress(&self) -> (usize, StatsTuple) {
        progress_tuple(self.0.take_progress())
    }

    /// Stop every thread and wait for them without the GIL.
    ///
    /// A panic on the producer raises `PanicException`.
    fn close(&self, py: Python<'_>) {
        py.detach(|| self.0.close());
    }

    /// Return an awaitable for the next completed batch, or None once the engine has stopped
    /// and every batch it produced was returned.
    ///
    /// A batch is `(games, move_searches, stats)`: one tuple per game in the
    /// `PackedTrainingBatch` layout with its worker index and episode id, then the
    /// progress since the last batch or `take_progress`. Concurrent calls receive
    /// batches in order. An engine failure raises.
    fn next_batch<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let next_batch = self.0.next_batch();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let Some(CompletedBatch { games, progress }) = next_batch.await.map_err(Error::from)?
            else {
                return Ok(None);
            };

            Python::attach(|py| {
                let games = games
                    .into_iter()
                    .map(|game| game_tuple(py, game))
                    .collect::<Vec<_>>();

                let (move_searches, stats) = progress_tuple(progress);

                Ok(Some((games, move_searches, stats)))
            })
        })
    }
}

fn progress_tuple(progress: EngineProgress) -> (usize, StatsTuple) {
    (progress.move_searches, stats_tuple(&progress.metrics))
}

fn stats_tuple(metrics: &EngineMetrics) -> StatsTuple {
    (
        metrics.visits_completed,
        metrics.inference_batches,
        metrics.inference_items,
        metrics.first_request_wait_time_us,
        metrics.batch_fill_time_us,
        metrics.predictor_time_us,
    )
}

/// Pack one game's examples into the `PackedTrainingBatch` byte layout.
///
/// Board and policy lengths come from the first example; every game has at
/// least one move, so at least one example.
fn game_tuple(py: Python<'_>, game: CompletedEpisode<TrainingExample>) -> GameTuple {
    let sample_count = game.examples.len();

    let (board_len, policy_len) = game
        .examples
        .first()
        .map_or((0, 0), |(board, _, policy, _)| (board.len(), policy.len()));

    let mut boards = Vec::with_capacity(sample_count * board_len);
    let mut to_plays = Vec::with_capacity(sample_count);
    let mut policies = Vec::with_capacity(sample_count * policy_len * size_of::<f32>());
    let mut outcomes = Vec::with_capacity(sample_count * size_of::<f32>());

    for (board, to_play, policy, outcome) in game.examples {
        boards.extend(board.into_iter().map(|cell| cell as u8));
        to_plays.push(to_play as u8);
        policies.extend(policy.into_iter().flat_map(f32::to_ne_bytes));
        outcomes.extend_from_slice(&outcome.to_ne_bytes());
    }

    (
        sample_count,
        board_len,
        policy_len,
        PyBytes::new(py, &boards).unbind(),
        PyBytes::new(py, &to_plays).unbind(),
        PyBytes::new(py, &policies).unbind(),
        PyBytes::new(py, &outcomes).unbind(),
        game.worker_index,
        game.episode_id,
    )
}

fn ensure_callable(predictor: &Py<PyAny>) -> Result<(), Error> {
    if Python::attach(|py| predictor.bind(py).is_callable()) {
        Ok(())
    } else {
        Err(Error::InvalidArgument(
            "self-play predictor must be callable".to_owned(),
        ))
    }
}
