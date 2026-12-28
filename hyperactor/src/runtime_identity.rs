/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Runtime-identity tagging: which Tokio runtime a thread belongs to.
//!
//! Monarch runs Python on more than one Tokio runtime: the shared control-plane
//! runtime that drives `PythonActor` dispatch, and separate data-plane runtimes
//! where GIL work runs safely, off the control plane (the tensor streams; the
//! RDMA managers, during buffer registration). The
//! hazard is contention on the shared runtime, where a thread holding the GIL
//! while blocked stalls every actor loop, supervisor, and network task on it.
//! So data-plane work runs on its own runtime, and control-plane GIL use is
//! kept to brief, sanctioned sites. This module records a thread's
//! [`RuntimeKind`] (stamped at thread start via `on_thread_start`, read via
//! [`current_runtime_kind`]) so GIL-entry sites can tell the two apart. An
//! unstamped thread is not owned by a Monarch runtime and reads as `None`.
//!
//! # Invariants (RI-*)
//!
//! - **RI-1 (unstamped-is-none):** [`current_runtime_kind`] returns `None` on
//!   any thread no runtime builder has tagged.
//! - **RI-2 (tagging-is-thread-local-and-once):** [`tag_current_thread`] sets
//!   only the current OS thread's marker, and only once.
//! - **RI-3 (data-plane-workers-tagged):** [`build_data_plane_runtime`] and
//!   [`try_build_data_plane_runtime`] stamp every worker thread of the runtime
//!   they build `DataPlane(label)`, via the builder's `on_thread_start`.
//! - **RI-4 (tagging-does-not-leak):** spawning work onto a tagged runtime does
//!   not change the spawning thread's observed kind.
//! - **RI-5 (process-lifetime-runtime):** the handle from
//!   [`build_data_plane_runtime`] or [`try_build_data_plane_runtime`] is kept
//!   alive by the `DATA_PLANE_RUNTIMES` registry and stays valid until the
//!   runtime is torn down by [`shutdown_data_plane_runtimes`] at process
//!   teardown. A spawn onto it afterwards doesn't panic, and once a worker has
//!   run the runtime's shutdown, the task is cancelled without running.
//! - **RI-6 (block-on-host-tagged):** a data-plane runtime hosted on a manually
//!   spawned thread that drives its work via `rt.block_on` must tag that hosting
//!   thread explicitly; `on_thread_start` stamps only the runtime's own worker
//!   threads, not the `block_on` caller.
//! - **RI-7 (teardown-registered):** every runtime from
//!   [`build_data_plane_runtime`] is registered in `DATA_PLANE_RUNTIMES` and shut
//!   down by [`shutdown_data_plane_runtimes`]. The pyo3 layer calls that at
//!   Python teardown before `Py_Finalize`; this crate stays Python-free.
//! - **RI-8 (shutdown-flag):** [`data_plane_shutdown_started`] is false until
//!   [`shutdown_data_plane_runtimes`] begins, and true from then on. The flag
//!   is set, and the registry drained, under the registry's lock before any
//!   runtime is shut down.
//! - **RI-9 (losing-build-publishes-nothing):** [`try_build_data_plane_runtime`]
//!   registers its runtime if data-plane shutdown hasn't started, so
//!   [`shutdown_data_plane_runtimes`] drains it. If shutdown has started, it
//!   registers nothing and publishes no handle: it releases the registry's
//!   lock, requests the runtime's shutdown, waits up to one second for it to
//!   stop, and only then returns `None`.

use std::cell::OnceCell;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

/// Which kind of Tokio runtime a thread belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RuntimeKind {
    /// The shared control-plane runtime that drives actor dispatch.
    /// Control-plane GIL use is kept to brief, sanctioned sites.
    ControlPlane,
    /// A runtime off the control plane. GIL work here is safe because it does
    /// not drive actor dispatch (the tensor streams; the RDMA managers during
    /// buffer registration).
    DataPlane(&'static str),
}

thread_local! {
    // A thread is unstamped until a runtime builder's `on_thread_start` tags it,
    // so non-runtime threads (e.g. Python-owned asyncio threads) read as `None`.
    static KIND: OnceCell<RuntimeKind> = const { OnceCell::new() };
}

/// Stamp the current thread with `kind`. Call from a runtime builder's
/// `on_thread_start` so every worker of that runtime carries the marker.
pub fn tag_current_thread(kind: RuntimeKind) {
    KIND.with(|k| k.set(kind).expect("runtime kind already tagged"));
}

/// The [`RuntimeKind`] of the current thread, if it is stamped.
pub fn current_runtime_kind() -> Option<RuntimeKind> {
    KIND.with(|k| k.get().copied())
}

/// Data-plane runtimes built by [`build_data_plane_runtime`] and
/// [`try_build_data_plane_runtime`], retained so they stay alive and can be
/// torn down at process teardown via [`shutdown_data_plane_runtimes`].
static DATA_PLANE_RUNTIMES: Mutex<Registry> = Mutex::new(Registry {
    shutdown_started: false,
    runtimes: Vec::new(),
});

/// Maximum time to wait for a new runtime to stop when process shutdown
/// prevents it from being registered. The builder requests shutdown before
/// returning to the caller.
const UNREGISTERED_RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Owns the data-plane runtimes that process teardown will stop. The flag
/// and the list share a lock so a fallible build can check for shutdown and
/// register its runtime in one step.
struct Registry {
    /// Once set, stays set. [`shutdown_data_plane_runtimes`] sets it before
    /// taking the runtimes out of the registry.
    shutdown_started: bool,
    /// Keeps the registered runtimes alive for callers holding their handles.
    /// Shutdown takes this list and stops the runtimes outside the lock.
    runtimes: Vec<tokio::runtime::Runtime>,
}

/// Lock the process-wide registry before checking shutdown or changing
/// the list of registered runtimes.
fn registry() -> MutexGuard<'static, Registry> {
    DATA_PLANE_RUNTIMES
        .lock()
        .expect("DATA_PLANE_RUNTIMES poisoned")
}

/// Build a dedicated data-plane runtime on its own OS thread, tagged
/// `DataPlane(label)`, and return a handle for spawning onto it.
///
/// The runtime runs on a standalone `std::thread` rather than a Tokio
/// `spawn_blocking` thread: a runtime-managed blocking thread is awaited at
/// teardown, so uninterruptible FFI (CUDA, NCCL, ibverbs) running on it would
/// hang shutdown forever. A standalone thread is not awaited. Its worker threads
/// are stamped `DataPlane(label)` via `on_thread_start`. The returned
/// [`Handle`](tokio::runtime::Handle) stays valid until the runtime (retained in
/// `DATA_PLANE_RUNTIMES`) is torn down by [`shutdown_data_plane_runtimes`] at
/// process teardown.
pub fn build_data_plane_runtime(
    label: &'static str,
    worker_threads: usize,
) -> tokio::runtime::Handle {
    build_on_own_thread(label, worker_threads, |rt| {
        let handle = rt.handle().clone();
        // Stash the owned runtime so it stays alive (its worker threads keep
        // running) and can be torn down at process teardown via
        // shutdown_data_plane_runtimes; the builder thread then exits.
        registry().runtimes.push(rt);
        handle
    })
}

/// Build a data-plane runtime and return its handle if registration succeeds.
///
/// The registry takes ownership of a registered runtime and shuts it down
/// at process teardown. If shutdown has already begun when the builder tries
/// to register, the builder requests shutdown of the new runtime, waits up
/// to one second, and returns `None` (RI-9).
pub fn try_build_data_plane_runtime(
    label: &'static str,
    worker_threads: usize,
) -> Option<tokio::runtime::Handle> {
    build_on_own_thread(label, worker_threads, register_unless_shut_down)
}

/// Build a `DataPlane(label)` runtime on a standalone thread, pass it to
/// `register` there, and return what `register` returns.
fn build_on_own_thread<T, F>(label: &'static str, worker_threads: usize, register: F) -> T
where
    T: Send + 'static,
    F: FnOnce(tokio::runtime::Runtime) -> T + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name(label.to_string())
        .spawn(move || {
            let rt = new_data_plane_runtime(label, worker_threads);
            tx.send(register(rt))
                .expect("failed to hand back data-plane runtime handle");
        })
        .expect("failed to spawn data-plane runtime thread");
    rx.recv()
        .expect("failed to receive data-plane runtime handle")
}

/// Create a Tokio runtime for data-plane work. Each worker is tagged
/// `DataPlane(label)` at startup so code running on it can identify
/// its runtime through [`current_runtime_kind`].
fn new_data_plane_runtime(label: &'static str, worker_threads: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .on_thread_start(move || tag_current_thread(RuntimeKind::DataPlane(label)))
        .enable_all()
        .build()
        .expect("failed to build data-plane runtime")
}

/// Register `rt` and return its handle. If shutdown has already begun,
/// release the registry lock, request shutdown of `rt`, and wait up to
/// the cleanup timeout before returning `None` (RI-9).
fn register_unless_shut_down(rt: tokio::runtime::Runtime) -> Option<tokio::runtime::Handle> {
    let mut registry = registry();
    if !registry.shutdown_started {
        let handle = rt.handle().clone();
        registry.runtimes.push(rt);
        return Some(handle);
    }

    drop(registry);
    shutdown_runtimes(vec![rt], UNREGISTERED_RUNTIME_SHUTDOWN_TIMEOUT);
    None
}

/// Report whether data-plane shutdown has begun (RI-8).
///
/// [`shutdown_data_plane_runtimes`] sets the flag as it takes the runtimes
/// out of the registry, before stopping them. The flag stays set for the
/// rest of the process.
pub fn data_plane_shutdown_started() -> bool {
    registry().shutdown_started
}

/// Mark data-plane shutdown as started and take the registered runtimes
/// (RI-8). Request shutdown of each runtime and wait up to `timeout` for
/// it to stop. A worker can still be running when that wait expires.
///
/// Python teardown calls this before finalizing the interpreter, with the
/// GIL released so workers can finish Python work during the wait.
pub fn shutdown_data_plane_runtimes(timeout: Duration) {
    // Set the flag and take the list under the same lock. A fallible build
    // then sees that shutdown has begun even while the runtimes are stopping.
    let runtimes: Vec<tokio::runtime::Runtime> = {
        let mut registry = registry();
        registry.shutdown_started = true;
        std::mem::take(&mut registry.runtimes)
    };
    shutdown_runtimes(runtimes, timeout);
}

/// Request shutdown of each runtime in turn, waiting up to `timeout` each
/// time.
fn shutdown_runtimes(runtimes: Vec<tokio::runtime::Runtime>, timeout: Duration) {
    for rt in runtimes {
        rt.shutdown_timeout(timeout);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // RI invariant coverage:
    // RI-1 (unstamped-is-none): tag_and_read_round_trip; build_data_plane_runtime_tags_workers.
    // RI-2 (tagging-is-thread-local-and-once): tag_and_read_round_trip;
    //   tag_current_thread_panics_when_retagged.
    // RI-3 (data-plane-workers-tagged): build_data_plane_runtime_tags_workers;
    //   builder_stops_runtime_if_shutdown_prevents_registration (its build
    //   before shutdown, through try_build_data_plane_runtime).
    // RI-4 (tagging-does-not-leak): build_data_plane_runtime_tags_workers.
    // RI-5 (process-lifetime-runtime): the registry keeps runtimes alive:
    //   builder_stops_runtime_if_shutdown_prevents_registration runs a task on
    //   a registered runtime before shutdown. These tests cover what a
    //   retained handle does after shutdown:
    //   spawn_after_shutdown_is_cancelled_unrun;
    //   spawn_while_sole_worker_is_busy_waits_then_is_cancelled.
    // RI-6 (block-on-host-tagged): on_thread_start_does_not_tag_the_block_on_thread.
    // RI-7 (teardown-registered): shutdown_aborts_in_flight_task;
    //   shutdown_runtimes_empty_is_noop. These use local runtimes. The
    //   tests that shut down the whole registry run in fresh processes.
    // RI-8 (shutdown-flag): shutdown_flag_is_set_before_runtimes_are_shut_down.
    //   That the flag and the drain share one critical section is structural.
    // RI-9 (losing-build-publishes-nothing):
    //   builder_stops_runtime_if_shutdown_prevents_registration. That a losing
    //   build releases the lock before shutting its runtime down is structural.

    // RI-1/RI-2: a fresh thread is unstamped; tagging then reads back on that thread.
    #[test]
    fn tag_and_read_round_trip() {
        // A fresh thread is unstamped.
        assert_eq!(current_runtime_kind(), None);
        tag_current_thread(RuntimeKind::ControlPlane);
        assert_eq!(current_runtime_kind(), Some(RuntimeKind::ControlPlane));
    }

    #[test]
    #[should_panic(expected = "runtime kind already tagged")]
    fn tag_current_thread_panics_when_retagged() {
        tag_current_thread(RuntimeKind::ControlPlane);
        tag_current_thread(RuntimeKind::DataPlane("test-dp"));
    }

    // RI-3/RI-4: workers are stamped DataPlane(label) while the caller stays unstamped.
    #[test]
    fn build_data_plane_runtime_tags_workers() {
        // The calling (test) thread is unstamped.
        assert_eq!(current_runtime_kind(), None);

        let handle = build_data_plane_runtime("test-dp", 1);
        let (tx, rx) = std::sync::mpsc::channel();
        handle.spawn(async move {
            let _ = tx.send(current_runtime_kind());
        });

        // A task on the data-plane runtime observes its DataPlane stamp,
        assert_eq!(rx.recv().unwrap(), Some(RuntimeKind::DataPlane("test-dp")));
        // while the stamp stays confined to that runtime's worker threads.
        assert_eq!(current_runtime_kind(), None);
    }

    // RI-6 (block-on-host-tagged): `rt.block_on` drives its future on the CALLING
    // thread, which is not a runtime worker, so `on_thread_start` does not cover
    // it. A thread that runs work via `block_on` (the StreamActor pattern) must
    // tag itself explicitly; the `on_thread_start` tag alone leaves it unstamped.
    #[test]
    fn on_thread_start_does_not_tag_the_block_on_thread() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .on_thread_start(|| tag_current_thread(RuntimeKind::DataPlane("x")))
                .enable_all()
                .build()
                .unwrap();
            // block_on runs on this (the calling) thread, which on_thread_start
            // does not tag -> still unstamped.
            let on_caller = rt.block_on(async { current_runtime_kind() });
            // a spawned task runs on a worker -> DataPlane.
            let on_worker = rt.block_on(async {
                tokio::spawn(async { current_runtime_kind() })
                    .await
                    .unwrap()
            });
            let _ = tx.send((on_caller, on_worker));
        });
        let (on_caller, on_worker) = rx.recv().unwrap();
        assert_eq!(on_caller, None);
        assert_eq!(on_worker, Some(RuntimeKind::DataPlane("x")));
    }

    // RI-7: shut down a runtime with an in-flight task, and confirm the task is
    // aborted. Built locally (not via the shared registry) so the test is
    // isolated. Race-safe: wait for the task to signal it is live and pending
    // before shutting down.
    #[test]
    fn shutdown_aborts_in_flight_task() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (live_tx, live_rx) = std::sync::mpsc::channel();
        let reached_end = Arc::new(AtomicBool::new(false));
        let reached_end_task = reached_end.clone();
        rt.spawn(async move {
            let _ = live_tx.send(()); // signal live before the long await
            tokio::time::sleep(Duration::from_secs(30)).await;
            reached_end_task.store(true, Ordering::SeqCst); // only if not aborted
        });
        live_rx.recv().unwrap(); // task is live and pending at the await

        shutdown_runtimes(vec![rt], Duration::from_millis(200));

        assert!(!reached_end.load(Ordering::SeqCst));
    }

    // RI-7: shutting down an empty set is a no-op (the idempotent second call).
    #[test]
    fn shutdown_runtimes_empty_is_noop() {
        shutdown_runtimes(vec![], Duration::from_secs(1));
    }

    const WAIT: Duration = Duration::from_secs(10);

    /// Submit work through a retained handle and check that Tokio cancels it
    /// without running the task body.
    fn assert_spawn_cancelled_unrun(handle: &tokio::runtime::Handle) {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let ran = Arc::new(AtomicBool::new(false));
        let join = handle.spawn({
            let ran = Arc::clone(&ran);
            async move { ran.store(true, Ordering::SeqCst) }
        });
        // Wait on a separate runtime so this timeout works after shutdown.
        let outcome = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { tokio::time::timeout(WAIT, join).await })
            .expect("the spawned task was resolved");
        assert!(
            outcome.as_ref().is_err_and(|e| e.is_cancelled()),
            "the spawn was cancelled, got {outcome:?}"
        );
        assert!(!ran.load(Ordering::SeqCst), "the spawned task never ran");
    }

    /// RI-5. Keep a handle while shutting down an idle runtime. Submitting
    /// work through that handle must return a cancelled task whose body
    /// never ran.
    #[test]
    fn spawn_after_shutdown_is_cancelled_unrun() {
        let rt = new_data_plane_runtime("test-dp-closed", 1);
        let handle = rt.handle().clone();
        shutdown_runtimes(vec![rt], WAIT);
        assert_spawn_cancelled_unrun(&handle);
    }

    /// RI-5. Keep the runtime's only worker busy until the shutdown wait
    /// returns. Work submitted through the old handle stays pending while
    /// the worker is busy. Once it can finish shutting down, Tokio cancels
    /// the new task without running it.
    #[test]
    fn spawn_while_sole_worker_is_busy_waits_then_is_cancelled() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering;

        let rt = new_data_plane_runtime("test-dp-busy", 1);
        let handle = rt.handle().clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        rt.spawn(async move {
            let _ = started_tx.send(());
            // Hold the only worker so it cannot finish shutting down yet.
            let _ = release_rx.recv_timeout(WAIT);
        });
        started_rx.recv_timeout(WAIT).expect("the worker is busy");

        shutdown_runtimes(vec![rt], Duration::from_millis(100));

        let ran = Arc::new(AtomicBool::new(false));
        let late = handle.spawn({
            let ran = Arc::clone(&ran);
            async move { ran.store(true, Ordering::SeqCst) }
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !late.is_finished(),
            "the late task waits while the worker is busy"
        );
        assert!(!ran.load(Ordering::SeqCst), "the late task didn't run");

        release_tx.send(()).expect("the busy task is still waiting");
        let outcome = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { tokio::time::timeout(WAIT, late).await })
            .expect("the late task was resolved once the worker was free");
        assert!(
            outcome.as_ref().is_err_and(|e| e.is_cancelled()),
            "the late task was cancelled, got {outcome:?}"
        );
        assert!(!ran.load(Ordering::SeqCst), "the late task never ran");
    }

    /// RI-8. The worker reads the flag before it returns. Starting shutdown
    /// must set the flag before waiting for that worker to finish. Run in
    /// a fresh process because the flag stays set for the life of the process.
    #[tokio::test]
    async fn shutdown_flag_is_set_before_runtimes_are_shut_down() {
        crate::testing::process_assertion::assert_termination_within(
            Duration::from_secs(60),
            || async {
                tokio::task::spawn_blocking(|| {
                    assert!(!data_plane_shutdown_started());
                    let handle = build_data_plane_runtime("test-dp-flag", 1);
                    let (started_tx, started_rx) = std::sync::mpsc::channel();
                    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
                    // The gate and the shutdown call wait longer than the poll
                    // below, so a flag set late fails at the poll.
                    handle.spawn(async move {
                        let _ = started_tx.send(());
                        let _ = release_rx.recv_timeout(2 * WAIT);
                        let _ = seen_tx.send(data_plane_shutdown_started());
                    });
                    started_rx.recv_timeout(WAIT).expect("the worker is busy");

                    let shutdown = std::thread::spawn(|| shutdown_data_plane_runtimes(2 * WAIT));
                    let deadline = std::time::Instant::now() + WAIT;
                    while !data_plane_shutdown_started() {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "shutdown set the flag while waiting for the busy worker"
                        );
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert!(
                        !shutdown.is_finished(),
                        "shutdown is still waiting for the busy worker"
                    );
                    release_tx.send(()).expect("the busy task is still waiting");
                    let seen = seen_rx
                        .recv_timeout(WAIT)
                        .expect("the released task read the flag");
                    shutdown.join().expect("shutdown returned");
                    assert!(seen, "the flag was set while shutdown was still waiting");
                    assert!(data_plane_shutdown_started());
                })
                .await
                .expect("the test body completed");
                // Exit 17 tells the parent that the child ran the test body
                // to completion. Libtest can exit 0 after running no tests.
                std::process::exit(17);
            },
            17,
        )
        .await
        .expect("the fresh process passed");
    }

    /// RI-9. Process shutdown stops a registered runtime. A runtime that was
    /// built earlier and reaches registration after shutdown must stop on
    /// that path too. A build started after shutdown also returns `None`.
    /// Run in a fresh process to give the test its own registry.
    #[tokio::test]
    async fn builder_stops_runtime_if_shutdown_prevents_registration() {
        crate::testing::process_assertion::assert_termination_within(
            Duration::from_secs(60),
            || async {
                tokio::task::spawn_blocking(|| {
                    let before = try_build_data_plane_runtime("test-dp-before", 1)
                        .expect("a build before shutdown registers");
                    let (kind_tx, kind_rx) = std::sync::mpsc::channel();
                    before.spawn(async move {
                        let _ = kind_tx.send(current_runtime_kind());
                    });
                    assert_eq!(
                        kind_rx
                            .recv_timeout(WAIT)
                            .expect("the registered runtime runs a task before shutdown"),
                        Some(RuntimeKind::DataPlane("test-dp-before")),
                        "try_build_data_plane_runtime tags its workers"
                    );
                    // Keep this runtime out of the registry until after
                    // shutdown. Save its handle to check that registration
                    // refusal also stopped it.
                    let paused = new_data_plane_runtime("test-dp-paused", 1);
                    let paused_handle = paused.handle().clone();

                    shutdown_data_plane_runtimes(WAIT);

                    assert!(
                        register_unless_shut_down(paused).is_none(),
                        "the paused build lost to shutdown"
                    );
                    assert_spawn_cancelled_unrun(&paused_handle);
                    assert!(
                        try_build_data_plane_runtime("test-dp-after", 1).is_none(),
                        "a build after shutdown returns None"
                    );
                    assert!(
                        registry().runtimes.is_empty(),
                        "no build that lost to shutdown was registered"
                    );
                    assert_spawn_cancelled_unrun(&before);
                })
                .await
                .expect("the test body completed");
                // Exit 17 tells the parent that the child ran the test body
                // to completion. Libtest can exit 0 after running no tests.
                std::process::exit(17);
            },
            17,
        )
        .await
        .expect("the fresh process passed");
    }
}
