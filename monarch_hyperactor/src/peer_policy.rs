/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Python admission policies for incoming TLS connections.
//!
//! After TLS verifies the peer's certificate, Hyperactor asks the policy
//! whether to admit the connection. It waits for the decision before reading
//! the first Monarch frame.
//!
//! Use [`register_peer_policy`] to install one policy for the process. The
//! callback receives the peer's certificate chain as `list[bytes]` and a dict
//! with the peer's address (`source`) and the listener's address (`dest`).
//! Return `True` to admit the peer or `False` to refuse it.
//!
//! The listener awaits the decision on the shared runtime that carries actor
//! messages. The adapter runs the Python callback on a separate runtime with
//! one worker, so policy checks run one at a time.
//!
//! ## Invariants (PP-*)
//!
//! - **PP-1 (run Python on the policy worker).** The calling task copies
//!   the certificate chain and addresses and clones a Rust `Arc`. The
//!   `DataPlane("peer-policy")` worker takes the GIL under
//!   `GilSite::PeerPolicy` and does all the Python work.
//! - **PP-2 (require a built-in bool).** Only Python's built-in `True`
//!   admits the connection. `False`, any other return value, or an
//!   exception refuses it. The refusal records the reason.
//! - **PP-3 (check for shutdown before calling Python).** `admit` checks
//!   before building the runtime or starting a task. A task checks again
//!   when it starts, so it can refuse without waiting for the GIL. It
//!   checks once more after taking the GIL, in case shutdown began while
//!   it was waiting. Passing that last check marks the callback in flight.
//! - **PP-4 (build the runtime on demand).** The first call that needs the
//!   runtime builds it with `try_build_data_plane_runtime`. The process
//!   caches the result. If data-plane shutdown has begun before the runtime
//!   can join Hyperactor's registry of data-plane runtimes, that call and
//!   every later call refuse the connection.
//! - **PP-5 (hold the slot until the task ends).** `admit` waits for the
//!   policy task to end. Hyperactor keeps the call's slot until then,
//!   even if the listener has already timed out.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use async_trait::async_trait;
use hyperactor::channel::ChannelAddr;
use hyperactor::channel::ChannelTransport;
use hyperactor::channel::admission::PeerCtx;
use hyperactor::channel::admission::PeerPolicy;
use hyperactor::channel::admission::Rejected;
use hyperactor::channel::admission::SetPeerPolicyError;
use hyperactor::channel::admission::set_peer_policy;
use hyperactor::runtime_identity::data_plane_shutdown_started;
use hyperactor::runtime_identity::try_build_data_plane_runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBool;
use pyo3::types::PyBytes;
use pyo3::types::PyDict;
use pyo3::types::PyList;
use rustls::pki_types::CertificateDer;
use tokio::runtime::Handle;

use crate::runtime::GilSite;
use crate::runtime::monarch_with_gil_blocking;

/// Cache the result of the first attempt that returns from creating the
/// policy runtime (PP-4). The cell starts empty. It stores the handle if
/// the runtime joins Hyperactor's registry of data-plane runtimes, or `None`
/// if data-plane shutdown began first. The result is kept for the life of
/// the process.
static POLICY_RUNTIME: OnceLock<Option<Handle>> = OnceLock::new();

/// Return the handle to the process's one-worker policy runtime, building
/// it on first use. Return `None` if data-plane shutdown began before the
/// runtime could join the registry of data-plane runtimes.
fn policy_runtime() -> Option<&'static Handle> {
    POLICY_RUNTIME
        .get_or_init(|| try_build_data_plane_runtime("peer-policy", 1))
        .as_ref()
}

/// Return the refusal shared by the shutdown checks before a callback starts.
fn shutdown_begun() -> Rejected {
    Rejected("data-plane shutdown has begun".to_string())
}

/// Run a Python admission policy for Hyperactor.
///
/// The listener waits for the admission result while the policy worker
/// builds the Python arguments and calls the function. The worker takes
/// the GIL on a separate runtime from the one that carries actor messages.
pub(crate) struct PyPeerPolicy {
    /// The callback `admit(chain: list[bytes], ctx: dict[str, str]) -> bool`.
    ///
    /// `chain` holds the certificates the peer presented, as DER bytes,
    /// leaf first. TLS authenticates the peer using the first certificate.
    /// The peer supplies the remaining certificates, which may include
    /// entries outside the verified path.
    /// `ctx` contains two channel-address strings. `source` is the peer's
    /// TCP address with its IP and source port, such as `tcp:[::1]:52814`.
    /// `dest` is the accepting listener's address, such as
    /// `metatls:host:443`.
    ///
    /// The listener clones the Rust `Arc` to give the policy task access
    /// to the callable without touching its Python reference count. Once
    /// registered, Hyperactor keeps the adapter for the life of the process,
    /// so dropping a task's clone releases only a Rust reference.
    callable: Arc<Py<PyAny>>,
}

impl PyPeerPolicy {
    /// Wrap `callable`, `admit(chain: list[bytes], ctx: dict) -> bool`.
    pub(crate) fn new(callable: Py<PyAny>) -> Self {
        Self {
            callable: Arc::new(callable),
        }
    }
}

#[async_trait]
impl PeerPolicy for PyPeerPolicy {
    /// Send the peer's certificate chain and addresses to the policy worker
    /// and wait for its decision. A task that panics or is cancelled yields
    /// a refusal.
    ///
    /// Await the task so Hyperactor keeps its admission slot until the task
    /// ends, even when the listener has timed out (PP-5).
    async fn admit(
        &self,
        chain: &[CertificateDer<'static>],
        ctx: &PeerCtx,
    ) -> Result<(), Rejected> {
        // Skip runtime initialization for calls that arrive during
        // shutdown (PP-3).
        if data_plane_shutdown_started() {
            return Err(shutdown_begun());
        }
        let Some(runtime) = policy_runtime() else {
            // Shutdown began before the runtime could join the registry of
            // data-plane runtimes. The cache keeps that result for the rest
            // of the process.
            return Err(shutdown_begun());
        };
        // A spawned task must own its inputs: it can outlast this future,
        // if the caller drops it.
        let call = PolicyCall {
            callable: Arc::clone(&self.callable),
            chain: chain.iter().map(|cert| cert.to_vec()).collect(),
            source: ctx.source.to_string(),
            dest: ctx.dest.to_string(),
        };
        // The task blocks the runtime's one worker for the whole call, so
        // calls run one at a time.
        let task = runtime.spawn(async move { call.run() });
        #[cfg(test)]
        probe::SPAWNED.fetch_add(1, probe::ORDERING);
        match task.await {
            Ok(verdict) => verdict,
            Err(join_error) => Err(Rejected(format!(
                "the peer policy task did not complete: {join_error}"
            ))),
        }
    }
}

/// The inputs for one admission check. The listener packages them as owned
/// Rust values, and the policy worker uses them to call Python.
struct PolicyCall {
    /// The shared Python callback the worker calls for a decision.
    callable: Arc<Py<PyAny>>,
    /// The certificates the peer presented, in DER, leaf first. TLS
    /// authenticated the peer using the first; the peer supplied the rest.
    chain: Vec<Vec<u8>>,
    /// The peer's TCP channel address, `tcp:<ip>:<port>`, as TCP `accept`
    /// reported it. Passed as `ctx["source"]`.
    source: String,
    /// Hyperactor's address for the listener that accepted the connection,
    /// including its transport. Passed as `ctx["dest"]`.
    dest: String,
}

impl PolicyCall {
    /// Run the admission check on the policy worker. If shutdown has begun
    /// when the task starts, refuse before trying to take the GIL. After
    /// the worker acquires the GIL, passing the final shutdown check marks
    /// the callback as in flight (PP-3).
    fn run(self) -> Result<(), Rejected> {
        if data_plane_shutdown_started() {
            return Err(shutdown_begun());
        }
        #[cfg(test)]
        probe::PASSED_START_CHECK.fetch_add(1, probe::ORDERING);
        monarch_with_gil_blocking(GilSite::PeerPolicy, |py| {
            // Taking the GIL can wait on other Python threads, so check
            // again: a callback that hasn't started by now doesn't start.
            if data_plane_shutdown_started() {
                return Err(shutdown_begun());
            }
            self.run_with_gil(py)
        })
    }

    /// Build the Python arguments and call the policy with the GIL held.
    /// Convert the callback's answer to Hyperactor's admission result:
    /// only a built-in `True` admits the connection (PP-2).
    fn run_with_gil(&self, py: Python<'_>) -> Result<(), Rejected> {
        let chain =
            PyList::new(py, self.chain.iter().map(|der| PyBytes::new(py, der))).map_err(|err| {
                Rejected(format!("couldn't pass the chain to the peer policy: {err}"))
            })?;
        let ctx = PyDict::new(py);
        ctx.set_item("source", &self.source)
            .and_then(|()| ctx.set_item("dest", &self.dest))
            .map_err(|err| {
                Rejected(format!(
                    "couldn't pass the addresses to the peer policy: {err}"
                ))
            })?;
        // Call the Python policy with the GIL held. A Python exception
        // refuses the connection.
        let verdict = self
            .callable
            .bind(py)
            .call1((chain, ctx))
            .map_err(|err| Rejected(format!("the peer policy raised {err}")))?;
        // The callback returned normally. Require a built-in bool and
        // include the returned type in the refusal if the check fails.
        let Ok(verdict) = verdict.cast::<PyBool>() else {
            return Err(Rejected(format!(
                "the peer policy returned a {}, not a bool",
                verdict
                    .get_type()
                    .name()
                    .map(|name| name.to_string())
                    .unwrap_or_else(|_| "value".to_string())
            )));
        };
        if verdict.is_true() {
            Ok(())
        } else {
            Err(Rejected("the peer policy refused the peer".to_string()))
        }
    }
}

/// Install a Python callback to decide which incoming TLS peers may connect.
///
/// Hyperactor calls `admit(chain, ctx)` after the TLS handshake on a
/// `tls://` or `metatls://` listener. `chain` holds the certificates the
/// peer presented, in DER, leaf first. TLS authenticates the peer using
/// the first certificate. The peer supplies the remaining certificates,
/// which may include entries outside the verified path. `ctx` has two
/// channel-address strings: `source` is the peer's TCP address
/// (`tcp:<ip>:<port>`), and `dest` is the listener's address. The callback
/// returns `True` to admit the connection or `False` to refuse it.
///
/// Registration returns `True` when it installs this callback and `False`
/// when the process already has a policy. If `TLS_PEER_POLICY_MAX_PENDING`
/// exceeds Tokio's semaphore limit, registration raises `ValueError`
/// before checking for an existing policy.
#[pyfunction]
fn register_peer_policy(admit: Py<PyAny>) -> PyResult<bool> {
    match set_peer_policy(Arc::new(PyPeerPolicy::new(admit))) {
        Ok(()) => Ok(true),
        Err(SetPeerPolicyError::AlreadySet) => Ok(false),
        Err(err @ SetPeerPolicyError::MaxPendingTooLarge { .. }) => {
            Err(PyValueError::new_err(err.to_string()))
        }
    }
}

/// Expose `register_peer_policy` in
/// `monarch._rust_bindings.monarch_hyperactor.peer_policy`.
///
/// Set `__module__` to that import path so Python introspection shows
/// where the function is available.
pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let function = wrap_pyfunction!(register_peer_policy, module.py())?;
    function.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.peer_policy",
    )?;
    module.add_function(function)
}

/// Let the Python installer tests check that policy registration leaves
/// the runtime uninitialized (PP-4).
///
/// Returns `true` once the cache holds the result of a build attempt that
/// returned: either a runtime handle, or `None` if data-plane shutdown began
/// before the runtime could join the registry of data-plane runtimes.
#[pyfunction]
#[pyo3(name = "_policy_runtime_built")]
fn policy_runtime_initialized() -> bool {
    POLICY_RUNTIME.get().is_some()
}

/// Start an admission check directly for the interpreter-exit test.
///
/// A background Rust thread drives `admit` so the test can start shutdown
/// while the check is still running. The adapter runs the Python callback
/// on the usual policy worker. When `admit` returns, the Rust thread writes
/// the result to `record` so the test can verify that the whole check finished.
///
/// Keep this test policy alive for the life of the process, as Hyperactor
/// does for a registered policy. That way the background thread can finish
/// during interpreter teardown without dropping the Python callable.
#[pyfunction]
#[pyo3(name = "_start_peer_policy_call")]
fn start_peer_policy_call(admit: Py<PyAny>, record: PathBuf) -> PyResult<()> {
    let policy: &'static PyPeerPolicy = Box::leak(Box::new(PyPeerPolicy::new(admit)));
    std::thread::Builder::new()
        .name("peer-policy-test-call".to_string())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for the test call");
            let ctx = PeerCtx {
                source: ChannelAddr::any(ChannelTransport::Local),
                dest: ChannelAddr::any(ChannelTransport::Local),
            };
            let verdict = runtime.block_on(policy.admit(&[CertificateDer::from(vec![0u8])], &ctx));
            if let Err(err) = std::fs::write(&record, format!("{verdict:?}")) {
                tracing::error!(%err, "couldn't record the test peer policy call's verdict");
            }
        })?;
    Ok(())
}

/// Add the peer policy test helpers to
/// `monarch._rust_bindings.monarch_hyperactor.testing`.
///
/// The installer tests use one helper to check when runtime setup happens.
/// The interpreter-exit test uses the other to start an admission check
/// that can still be running when shutdown begins.
pub(crate) fn register_testing_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(policy_runtime_initialized, module)?)?;
    module.add_function(wrap_pyfunction!(start_peer_policy_call, module)?)?;
    Ok(())
}

/// Let tests wait for a policy call to reach a specific point before
/// starting shutdown, then check how far other calls got.
#[cfg(test)]
mod probe {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    /// Use one order for the worker updates and test reads across threads.
    pub(super) const ORDERING: Ordering = Ordering::SeqCst;

    /// Counts tasks `admit` submitted to the policy runtime. The shutdown
    /// test checks that a new connection can be refused before submission.
    pub(super) static SPAWNED: AtomicUsize = AtomicUsize::new(0);
    /// Counts tasks that passed the shutdown check at task start, just
    /// before trying to take the GIL. The test can hold the GIL and wait
    /// for this count to change before starting shutdown.
    pub(super) static PASSED_START_CHECK: AtomicUsize = AtomicUsize::new(0);
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use std::time::Instant;

    use hyperactor::channel;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::channel::ChannelTransport;
    use hyperactor::channel::Rx;
    use hyperactor::channel::TlsAddr;
    use hyperactor::channel::Tx;
    use hyperactor::config::Pem;
    use hyperactor::config::TLS_CA;
    use hyperactor::config::TLS_CERT;
    use hyperactor::config::TLS_KEY;
    use hyperactor::config::TLS_PEER_POLICY_MAX_PENDING;
    use hyperactor::config::TLS_PEER_POLICY_TIMEOUT;
    use hyperactor::runtime_identity::RuntimeKind;
    use hyperactor::runtime_identity::current_runtime_kind;
    use hyperactor::runtime_identity::shutdown_data_plane_runtimes;
    use hyperactor::testing::process_assertion::assert_termination_within;
    use pyo3::types::PyCFunction;

    use super::*;
    use crate::runtime::ensure_python;
    use crate::runtime::get_gil_on_control_plane;
    use crate::runtime::get_tokio_runtime;

    const WAIT: Duration = Duration::from_secs(10);

    fn ctx() -> PeerCtx {
        PeerCtx {
            source: ChannelAddr::any(ChannelTransport::Local),
            dest: ChannelAddr::any(ChannelTransport::Local),
        }
    }

    fn chain() -> Vec<CertificateDer<'static>> {
        vec![CertificateDer::from(vec![1u8, 2, 3])]
    }

    /// Run a Python snippet that defines `admit(chain, ctx)` and wrap the
    /// function as a test policy. Keep an owned reference to `admit` so the
    /// policy worker can call it after this helper releases the GIL.
    fn python_policy(source: &CStr) -> Arc<PyPeerPolicy> {
        ensure_python();
        monarch_with_gil_blocking(GilSite::Test, |py| {
            let module = PyModule::from_code(py, source, c"policy.py", c"policy")
                .expect("the policy compiles");
            Arc::new(PyPeerPolicy::new(
                module.getattr("admit").expect("it defines admit").unbind(),
            ))
        })
    }

    /// Expose `f` as a Python callable so tests go through the adapter's
    /// usual call path. The closure receives the GIL token, letting tests
    /// check which worker called it or release the GIL while they wait.
    fn closure_policy<F>(f: F) -> Arc<PyPeerPolicy>
    where
        F: Fn(Python<'_>) -> PyResult<bool> + Send + 'static,
    {
        ensure_python();
        monarch_with_gil_blocking(GilSite::Test, |py| {
            let callable =
                PyCFunction::new_closure(py, None, None, move |args, _kwargs| f(args.py()))
                    .expect("a callable");
            Arc::new(PyPeerPolicy::new(callable.into_any().unbind()))
        })
    }

    /// Start an admission check where a TLS listener would start it: on a
    /// control-plane worker. The test supplies the peer data and waits for
    /// the verdict. The spawn matters because `block_on` alone would run
    /// `admit` on the calling test thread.
    fn admit_on_control_plane(policy: Arc<PyPeerPolicy>) -> Result<(), Rejected> {
        get_tokio_runtime().block_on(async move {
            tokio::spawn(async move { policy.admit(&chain(), &ctx()).await })
                .await
                .expect("the listener's task completed")
        })
    }

    /// Wait for a test condition that another thread can make true.
    /// Fail after `WAIT` and report which event the test was waiting for.
    fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting until {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Require the policy to refuse and return the reason for the test to
    /// inspect.
    fn refusal_reason(verdict: Result<(), Rejected>) -> String {
        verdict.expect_err("the policy refused").0
    }

    /// Run `body` in a fresh process, where nothing is registered and the
    /// policy runtime and the shutdown flag are new. `deadline` exceeds the
    /// sum of `body`'s own waits, so a slow failure reports as a failure.
    async fn in_fresh_process(deadline: Duration, body: fn()) {
        assert_termination_within(
            deadline,
            || async move {
                tokio::task::spawn_blocking(body)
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

    /// PP-2: `True` admits, with the chain and the addresses passed in.
    /// `False`, a value that isn't a bool, or an exception refuses, and the
    /// refusal says which.
    #[test]
    fn test_verdicts() {
        let checks_arguments = python_policy(
            c"def admit(chain, ctx):\n    return chain == [b'\\x01\\x02\\x03'] and set(ctx) == {'source', 'dest'}\n",
        );
        assert_eq!(admit_on_control_plane(checks_arguments), Ok(()));

        let refuses = python_policy(c"def admit(chain, ctx):\n    return False\n");
        assert!(refusal_reason(admit_on_control_plane(refuses)).contains("refused the peer"));

        let not_a_bool = python_policy(c"def admit(chain, ctx):\n    return 'yes'\n");
        assert!(refusal_reason(admit_on_control_plane(not_a_bool)).contains("not a bool"));

        // PyO3's bool conversion accepts NumPy's bool scalars, by type name.
        let numpy_true = python_policy(
            c"class bool_:\n    def __bool__(self):\n        return True\nbool_.__module__ = 'numpy'\ndef admit(chain, ctx):\n    return bool_()\n",
        );
        assert!(refusal_reason(admit_on_control_plane(numpy_true)).contains("not a bool"));

        let raises = python_policy(c"def admit(chain, ctx):\n    raise ValueError('no entry')\n");
        assert!(refusal_reason(admit_on_control_plane(raises)).contains("no entry"));
    }

    /// PP-1: called from a control-plane task, as a TLS listener calls it, the
    /// callback runs on the policy thread, and no unsanctioned GIL use is
    /// counted on the control plane.
    #[test]
    fn test_callback_runs_on_the_policy_thread() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let policy = closure_policy({
            let seen = Arc::clone(&seen);
            move |_py| {
                seen.lock().unwrap().push(current_runtime_kind());
                Ok(true)
            }
        });
        let before = get_gil_on_control_plane();
        assert_eq!(admit_on_control_plane(policy), Ok(()));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![Some(RuntimeKind::DataPlane("peer-policy"))]
        );
        assert_eq!(get_gil_on_control_plane(), before);
    }

    /// PP-4: registering a policy builds no runtime; its first call does.
    #[tokio::test]
    async fn test_runtime_is_built_by_the_first_call() {
        in_fresh_process(Duration::from_secs(60), || {
            let policy = closure_policy(|_py| Ok(true));
            assert!(POLICY_RUNTIME.get().is_none());
            set_peer_policy(Arc::clone(&policy) as Arc<dyn PeerPolicy>)
                .expect("the first registration");
            assert!(
                POLICY_RUNTIME.get().is_none(),
                "registration built no runtime"
            );
            assert_eq!(admit_on_control_plane(policy), Ok(()));
            assert!(
                POLICY_RUNTIME.get().is_some_and(Option::is_some),
                "the first call built the runtime"
            );
        })
        .await;
    }

    /// `register_peer_policy` refused for a cap above Tokio's limit registers
    /// nothing: once the cap is back in range, a registration succeeds.
    #[tokio::test]
    async fn test_registration_refused_for_a_large_cap_registers_nothing() {
        in_fresh_process(Duration::from_secs(60), || {
            ensure_python();
            let admits = || {
                monarch_with_gil_blocking(GilSite::Test, |py| {
                    PyModule::from_code(
                        py,
                        c"def admit(chain, ctx):\n    return True\n",
                        c"policy.py",
                        c"policy",
                    )
                    .and_then(|module| module.getattr("admit"))
                    .expect("a policy")
                    .unbind()
                })
            };
            let config = hyperactor_config::global::lock();
            {
                let _max_pending = config.override_key(
                    TLS_PEER_POLICY_MAX_PENDING,
                    hyperactor_config::NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1)
                        .expect("non-zero"),
                );
                let err = register_peer_policy(admits()).expect_err("the cap is too large");
                monarch_with_gil_blocking(GilSite::Test, |py| {
                    assert!(err.is_instance_of::<PyValueError>(py), "got {err}");
                });
            }
            assert!(
                register_peer_policy(admits()).expect("the cap is in range"),
                "nothing was registered before"
            );
        })
        .await;
    }

    /// PP-3: data-plane shutdown begins while a callback is running, with the
    /// GIL released, and another call is queued. The shutdown wait ends
    /// within its bound without waiting for the running callback. A new call
    /// refuses before spawning. The queued call refuses without calling
    /// Python, and the running callback's verdict stands.
    #[tokio::test]
    async fn test_no_callback_starts_once_shutdown_begins() {
        in_fresh_process(Duration::from_secs(60), || {
            let calls = Arc::new(AtomicUsize::new(0));
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let release_rx = Mutex::new(release_rx);
            let policy = closure_policy({
                let calls = Arc::clone(&calls);
                move |py| {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        let _ = started_tx.send(());
                        py.detach(|| {
                            let _ = release_rx.lock().unwrap().recv_timeout(WAIT);
                        });
                    }
                    Ok(true)
                }
            });

            let running = std::thread::spawn({
                let policy = Arc::clone(&policy);
                move || admit_on_control_plane(policy)
            });
            started_rx
                .recv_timeout(WAIT)
                .expect("the first callback started");
            let queued = std::thread::spawn({
                let policy = Arc::clone(&policy);
                move || admit_on_control_plane(policy)
            });
            wait_until("the second call is queued", || {
                probe::SPAWNED.load(Ordering::SeqCst) == 2
            });

            let started = Instant::now();
            shutdown_data_plane_runtimes(Duration::from_millis(200));
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "the shutdown wait ended within its bound, took {:?}",
                started.elapsed()
            );

            let spawned = probe::SPAWNED.load(Ordering::SeqCst);
            assert_eq!(
                admit_on_control_plane(Arc::clone(&policy)),
                Err(shutdown_begun())
            );
            assert_eq!(
                probe::SPAWNED.load(Ordering::SeqCst),
                spawned,
                "the new call refused before spawning"
            );

            release_tx.send(()).expect("the first callback is waiting");
            assert_eq!(running.join().unwrap(), Ok(()));
            assert!(queued.join().unwrap().is_err(), "the queued call refused");
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "only the first callback ran"
            );
            assert_eq!(
                probe::PASSED_START_CHECK.load(Ordering::SeqCst),
                1,
                "the queued task refused at its start, without taking the GIL"
            );
        })
        .await;
    }

    /// PP-3: a task waiting for the GIL when data-plane shutdown begins
    /// refuses once it holds the GIL, and the callback never runs.
    #[tokio::test]
    async fn test_task_waiting_for_the_gil_refuses_once_shutdown_begins() {
        in_fresh_process(Duration::from_secs(60), || {
            let calls = Arc::new(AtomicUsize::new(0));
            let policy = closure_policy({
                let calls = Arc::clone(&calls);
                move |_py| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(true)
                }
            });

            let (held_tx, held_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                monarch_with_gil_blocking(GilSite::Test, |_py| {
                    let _ = held_tx.send(());
                    let _ = release_rx.recv_timeout(WAIT);
                })
            });
            held_rx.recv_timeout(WAIT).expect("the GIL is held");

            let call = std::thread::spawn({
                let policy = Arc::clone(&policy);
                move || admit_on_control_plane(policy)
            });
            wait_until("the task passed its start check", || {
                probe::PASSED_START_CHECK.load(Ordering::SeqCst) == 1
            });
            shutdown_data_plane_runtimes(Duration::from_millis(200));

            release_tx.send(()).expect("the holder is waiting");
            holder.join().unwrap();
            assert_eq!(call.join().unwrap(), Err(shutdown_begun()));
            assert_eq!(calls.load(Ordering::SeqCst), 0, "the callback never ran");
        })
        .await;
    }

    struct Material {
        ca: String,
        cert: String,
        key: String,
    }

    /// A CA, and a certificate it signs for `localhost` that serves as both
    /// server and client.
    fn material() -> Material {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
            "::1".to_string(),
        ])
        .unwrap();
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params.signed_by(&key, &ca).unwrap();
        Material {
            ca: ca.pem(),
            cert: cert.pem(),
            key: key.serialize_pem(),
        }
    }

    /// Whether a captured log line contains every one of `fragments`.
    fn logged(fragments: &[&str]) -> bool {
        logged_after(0, fragments)
    }

    /// A refusal because every slot is in use.
    const CAP_FULL: &[&str] = &[
        "refused an incoming TLS connection",
        "peer policy calls are already in flight",
    ];

    /// How many bytes of log have been captured.
    fn log_len() -> usize {
        tracing_test::internal::global_buf().lock().unwrap().len()
    }

    /// Whether a log line captured after the first `offset` bytes contains
    /// every one of `fragments`.
    fn logged_after(offset: usize, fragments: &[&str]) -> bool {
        let buf = tracing_test::internal::global_buf().lock().unwrap();
        String::from_utf8_lossy(&buf[offset.min(buf.len())..])
            .lines()
            .any(|line| fragments.iter().all(|fragment| line.contains(fragment)))
    }

    /// PP-1 and PP-5 behind real TLS connections, with one slot for policy
    /// calls and a 500 ms deadline. The first connection is admitted. The
    /// second sender's first callback is held: that connection is refused at
    /// the deadline, and the call keeps the only slot, so the second
    /// sender's reconnections are refused at once, still after three times
    /// the deadline, and no other call is spawned. Meanwhile the first
    /// connection keeps carrying messages. Once the callback is released, a
    /// later call admits the second sender. Every callback runs on the
    /// policy thread, with no unsanctioned GIL use on the control plane.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "tracing_test::traced_test macro expansion holds tracing::span::Entered across awaits; can't be fixed in our code"
    )]
    #[tracing_test::traced_test]
    #[tokio::test]
    async fn test_tls_connections_through_a_python_policy() {
        in_fresh_process(Duration::from_secs(180), || {
            let material = material();
            let config = hyperactor_config::global::lock();
            let _cert = config.override_key(TLS_CERT, Pem::Value(material.cert.into_bytes()));
            let _key = config.override_key(TLS_KEY, Pem::Value(material.key.into_bytes()));
            let _ca = config.override_key(TLS_CA, Pem::Value(material.ca.into_bytes()));
            let _timeout = config.override_key(TLS_PEER_POLICY_TIMEOUT, Duration::from_millis(500));
            let _max_pending = config.override_key(
                TLS_PEER_POLICY_MAX_PENDING,
                hyperactor_config::NonZeroUsize::new(1).expect("1 is non-zero"),
            );

            // Set once the first connection is admitted, so the call held is
            // the second sender's.
            let armed = Arc::new(AtomicBool::new(false));
            let held = Arc::new(AtomicBool::new(false));
            let kinds = Arc::new(Mutex::new(Vec::new()));
            let finished = Arc::new(AtomicBool::new(false));
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let release_rx = Mutex::new(release_rx);
            let policy = closure_policy({
                let armed = Arc::clone(&armed);
                let held = Arc::clone(&held);
                let kinds = Arc::clone(&kinds);
                let finished = Arc::clone(&finished);
                move |py| {
                    kinds.lock().unwrap().push(current_runtime_kind());
                    if armed.load(Ordering::SeqCst) && !held.swap(true, Ordering::SeqCst) {
                        py.detach(|| {
                            let _ = release_rx.lock().unwrap().recv_timeout(4 * WAIT);
                        });
                        finished.store(true, Ordering::SeqCst);
                    }
                    Ok(true)
                }
            });
            set_peer_policy(policy).expect("the first registration");
            let before = get_gil_on_control_plane();

            let runtime = get_tokio_runtime();
            let (addr, mut rx) = runtime
                .block_on(async {
                    channel::serve::<u64>(ChannelAddr::Tls(TlsAddr::new("localhost", 0)))
                })
                .expect("served");
            let mut recv = || {
                runtime
                    .block_on(async { tokio::time::timeout(2 * WAIT, rx.recv()).await })
                    .expect("a message arrived in time")
                    .expect("the channel is open")
            };

            let first = runtime
                .block_on(async { channel::dial::<u64>(addr.clone()) })
                .expect("dialed");
            first.post(1);
            assert_eq!(recv(), 1, "the first connection was admitted");
            armed.store(true, Ordering::SeqCst);

            let second = runtime
                .block_on(async { channel::dial::<u64>(addr.clone()) })
                .expect("dialed");
            second.post(2);
            wait_until(
                "the held call's connection is refused at the deadline",
                || {
                    logged(&[
                        "refused an incoming TLS connection",
                        "did not answer within",
                    ])
                },
            );
            let held_since = Instant::now();
            wait_until(
                "a reconnection is refused while the call keeps its slot",
                || logged(CAP_FULL),
            );
            // Still held after three times the deadline: a reconnection made
            // after that is refused at once too.
            std::thread::sleep(Duration::from_millis(1500).saturating_sub(held_since.elapsed()));
            let mark = log_len();
            wait_until(
                "a later reconnection is refused, the slot still held",
                || logged_after(mark, CAP_FULL),
            );
            assert_eq!(
                probe::SPAWNED.load(Ordering::SeqCst),
                2,
                "the refused reconnections spawned no call"
            );

            first.post(10);
            assert_eq!(recv(), 10, "the admitted connection kept carrying messages");
            assert!(
                !finished.load(Ordering::SeqCst),
                "the held callback is still running"
            );

            release_tx.send(()).expect("the held callback is waiting");
            assert_eq!(recv(), 2, "a later call admitted the second sender");
            assert!(finished.load(Ordering::SeqCst));
            assert!(
                kinds
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|kind| *kind == Some(RuntimeKind::DataPlane("peer-policy"))),
                "every callback ran on the policy thread"
            );
            assert_eq!(get_gil_on_control_plane(), before);
        })
        .await;
    }
}
