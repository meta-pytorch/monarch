/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The producer thread: forwarding worker output to the engine's consumer.

use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::SyncSender;
use std::thread;

use tokio::runtime::Runtime;
use tokio::sync::Notify;
use tokio::sync::mpsc::Sender;

use crate::CompletedEpisode;
use crate::EngineMetrics;
use crate::StreamError;
use crate::StreamOutput;
use crate::error::panic_message;
use crate::worker::WorkerReport;

const STREAM_COMPLETED_EXAMPLE_CAP: usize = 2_048;

/// The receiving end of an engine's output stream; an error is the last item before the channel closes.
pub type StreamOutputReceiver<Example> =
    tokio::sync::mpsc::Receiver<Result<StreamOutput<Example>, StreamError>>;

/// Move searches and engine metrics accumulated since the last completed batch or progress read.
#[derive(Default)]
pub struct EngineProgress {
    /// Move searches completed.
    pub move_searches: usize,
    /// Search and inference counters of those searches.
    pub metrics: EngineMetrics,
}

/// Completed games, and the progress since the previous batch or progress read.
pub struct CompletedBatch<Example> {
    /// Games that finished since the previous batch, in output order.
    pub games: Vec<CompletedEpisode<Example>>,
    /// Progress since the previous batch or `SelfPlayEngine::take_progress`.
    pub progress: EngineProgress,
}

/// Run `body` on the current engine thread and tell the producer why it stopped, unless shutdown stopped it.
///
/// A panic stops the engine as `StreamError::Panicked`. Without this, the other
/// threads keep the output channel open and the engine runs on without the
/// panicked thread. Unwind safety holds because `body` owns the thread's state,
/// and a shared mutex that `body` held while it panicked is poisoned.
pub(crate) fn run_engine_thread<Example>(
    body: impl FnOnce() -> Result<(), StreamError>,
    output_tx: &SyncSender<Result<WorkerReport<Example>, StreamError>>,
    shutdown: &AtomicBool,
) {
    let result = panic::catch_unwind(AssertUnwindSafe(body));

    if shutdown.load(Ordering::Relaxed) {
        return;
    }

    let thread = thread::current().name().unwrap_or("unnamed").to_owned();

    let error = match result {
        Ok(Ok(())) => StreamError::StoppedEarly { thread },
        Ok(Err(source)) => StreamError::ThreadFailed {
            thread,
            source: Box::new(source),
        },
        Err(payload) => StreamError::Panicked {
            thread,
            message: panic_message(payload.as_ref()),
        },
    };

    let _sent = output_tx.send(Err(error));
}

/// Forward worker batches, with the inference metrics gathered since, until a thread fails, the consumer leaves, or shutdown is requested.
///
/// Every engine thread drops its output sender when it stops, so `recv` ends
/// after shutdown without a timeout. A send waits while the consumer's channel
/// is full, and gives up once the consumer drops its receiver or
/// `shutdown_requested` is notified, so shutdown never waits for a consumer.
pub(crate) fn forward_worker_output<Example>(
    worker_output_rx: &Receiver<Result<WorkerReport<Example>, StreamError>>,
    inference_metrics_rx: &Receiver<EngineMetrics>,
    output_tx: &Sender<Result<StreamOutput<Example>, StreamError>>,
    shutdown: &AtomicBool,
    shutdown_requested: &Notify,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("should build a runtime without IO or timer drivers");

    let send = |output| send_unless_shut_down(&runtime, output_tx, output, shutdown_requested);

    loop {
        let batch = match worker_output_rx.recv() {
            Ok(Ok(batch)) => batch,
            Ok(Err(error)) => {
                let _sent = send(Err(error));

                return;
            }
            Err(_) => {
                if !shutdown.load(Ordering::Relaxed) {
                    let _sent = send(Err(StreamError::ThreadsStopped));
                }

                return;
            }
        };

        let mut metrics = batch.metrics;

        inference_metrics_rx
            .try_iter()
            .for_each(|inference_metrics| metrics.combine(inference_metrics));

        let forwarded = StreamOutput::split(batch.completed_games, batch.move_searches, metrics)
            .into_iter()
            .all(|output| send(Ok(output)));

        if !forwarded {
            return;
        }
    }
}

/// Send `output`, waiting while the channel is full; return false if the consumer left or shutdown came first.
fn send_unless_shut_down<T>(
    runtime: &Runtime,
    output_tx: &Sender<T>,
    output: T,
    shutdown_requested: &Notify,
) -> bool {
    runtime.block_on(async {
        tokio::select! {
            sent = output_tx.send(output) => sent.is_ok(),
            () = shutdown_requested.notified() => false,
        }
    })
}

impl<Example> StreamOutput<Example> {
    /// Chunk completed games into outputs of at most `STREAM_COMPLETED_EXAMPLE_CAP` examples.
    ///
    /// A single game larger than the cap gets its own output. Only the final output
    /// carries `move_searches` and `metrics`, so totals are not counted twice. With
    /// no games, the result is one output holding only the counters.
    fn split(
        completed_games: Vec<CompletedEpisode<Example>>,
        move_searches: usize,
        mut metrics: EngineMetrics,
    ) -> Vec<Self> {
        let mut chunks = Vec::new();
        let mut chunk = Vec::new();
        let mut chunk_example_count = 0usize;

        for episode in completed_games {
            if !chunk.is_empty()
                && chunk_example_count.saturating_add(episode.examples.len())
                    > STREAM_COMPLETED_EXAMPLE_CAP
            {
                chunks.push(std::mem::take(&mut chunk));
                chunk_example_count = 0;
            }

            chunk_example_count = chunk_example_count.saturating_add(episode.examples.len());
            chunk.push(episode);
        }

        chunks.push(chunk);

        let final_chunk_index = chunks.len() - 1;

        chunks
            .into_iter()
            .enumerate()
            .map(|(index, completed_games)| {
                let is_final_chunk = index == final_chunk_index;

                Self {
                    completed_games,
                    move_searches: if is_final_chunk { move_searches } else { 0 },
                    metrics: if is_final_chunk {
                        std::mem::take(&mut metrics)
                    } else {
                        EngineMetrics::default()
                    },
                }
            })
            .collect()
    }
}
