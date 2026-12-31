/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::sync::Arc;
use std::time::Duration;

use hyperactor::Instance;
use hyperactor::actor::AbortReason;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::TypedError;
use hyperactor::context;
use hyperactor::proc::DEFAULT_STOP_CHILDREN_TIMEOUT;
use hyperactor_mesh::casting::CastInfo;
use hyperactor_mesh::supervision::injected_failure_reason;
use ndslice::Extent;
use ndslice::Point;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyType;

use crate::actor::ExecutionTracker;
use crate::actor::PythonActor;
use crate::actor::root_client_actor;
use crate::mailbox::PyMailbox;
use crate::pickle::pickle_to_part;
use crate::proc::PyActorAddr;
use crate::runtime;
use crate::shape::PyPoint;
use crate::supervision::PickledException;

#[pyclass(
    name = "Instance",
    module = "monarch._src.actor.actor_mesh",
    from_py_object
)]
pub struct PyInstance {
    inner: Instance<PythonActor>,
    #[pyo3(get, set)]
    proc_mesh: Option<Py<PyAny>>,
    #[pyo3(get, set, name = "_controller_controller")]
    controller_controller: Option<Py<PyAny>>,
    #[pyo3(get, set)]
    pub(crate) rank: PyPoint,
    #[pyo3(get, set, name = "_children")]
    children: Option<Py<PyAny>>,

    #[pyo3(get, set, name = "name")]
    name: String,
    /// The Python class of the actor this instance runs, recorded at init,
    /// and `RootClientActor` for the root client. Python derives
    /// `class_name` from it.
    #[pyo3(get, set, name = "actor_class")]
    actor_class: Option<Py<PyType>>,
    #[pyo3(get, set, name = "creator")]
    creator: Option<Py<PyAny>>,

    #[pyo3(get, set, name = "_mock_tensor_engine_factory")]
    mock_tensor_engine_factory: Option<Py<PyAny>>,

    /// Per-actor execution tracker -- a clone of the `PythonActor`'s `Arc`,
    /// injected when the actor's own `PyInstance` is created. `None` for
    /// root-client / `From`-built instances, which never bracket handlers.
    /// Not exposed to Python.
    execution_tracker: Option<Arc<ExecutionTracker>>,
}

impl Clone for PyInstance {
    fn clone(&self) -> Self {
        PyInstance {
            inner: self.inner.clone_for_py(),
            proc_mesh: self.proc_mesh.clone(),
            controller_controller: self.controller_controller.clone(),
            rank: self.rank.clone(),
            children: self.children.clone(),
            name: self.name.clone(),
            actor_class: self.actor_class.clone(),
            creator: self.creator.clone(),
            mock_tensor_engine_factory: self.mock_tensor_engine_factory.clone(),
            execution_tracker: self.execution_tracker.clone(),
        }
    }
}

impl std::ops::Deref for PyInstance {
    type Target = Instance<PythonActor>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

#[pymethods]
impl PyInstance {
    #[getter]
    pub(crate) fn _mailbox(&self) -> PyMailbox {
        PyMailbox {
            inner: self.inner.mailbox_for_py().clone(),
        }
    }

    #[getter]
    pub fn actor_id(&self) -> PyActorAddr {
        let actor_id: hyperactor::ActorAddr = self.inner.self_addr().clone();
        actor_id.into()
    }

    #[pyo3(signature = (reason = None))]
    fn abort(&self, reason: Option<&str>) -> PyResult<()> {
        let reason = reason.unwrap_or("(no reason provided)");
        Ok(self.inner.abort(reason).map_err(anyhow::Error::from)?)
    }

    #[pyo3(signature = (reason = None))]
    fn _inject_failure(&self, reason: Option<&str>) -> PyResult<()> {
        let reason = injected_failure_reason(reason.unwrap_or("(no reason provided)"));
        Ok(self.inner.abort(&reason).map_err(anyhow::Error::from)?)
    }

    #[pyo3(signature = (reason = None))]
    fn kill(&self, reason: Option<&str>) -> PyResult<()> {
        let reason = reason.unwrap_or("(no reason provided)");
        Ok(self.inner.kill(reason).map_err(anyhow::Error::from)?)
    }

    /// Kill this actor because `error`, an `ActorError`, escaped its code.
    /// Supervisors receive `report` as the failure's text and `error` as its
    /// exception. If `error` cannot be pickled, they receive only `report`.
    fn _kill_with_exception(
        &self,
        py: Python<'_>,
        report: String,
        error: Py<PyAny>,
    ) -> PyResult<()> {
        let reason = match pickle_to_part(py, &error) {
            Ok(payload) => AbortReason::Error(TypedError::new(report, &PickledException(payload))),
            Err(err) => {
                tracing::warn!(
                    actor_id = %self.inner.self_addr(),
                    error = %err,
                    "kill with exception: cannot pickle exception; sending its report only",
                );
                AbortReason::Message(report)
            }
        };
        Ok(self
            .inner
            .kill_with_reason(reason)
            .map_err(anyhow::Error::from)?)
    }

    #[pyo3(signature = (reason = None))]
    fn stop(&self, reason: Option<&str>) -> PyResult<()> {
        tracing::info!(actor_id = %self.inner.self_addr(), "stopping PyInstance");
        let reason = reason.unwrap_or("(no reason provided)");
        self.inner
            .stop(reason)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// Mark this actor as system/infrastructure.
    ///
    /// **PY-SYS-2:** Python actors use the `_is_system_actor = True`
    /// class attribute so that this is called during actor init,
    /// before ProcAgent publishes its first introspection snapshot.
    fn set_system(&self) {
        self.inner.set_system();
    }

    /// Reserve `count` ordering seqs against the receiver actor's
    /// `PythonMessage` handler port. Subsequent fire-and-forget
    /// endpoint sends to `receiver` pick up at the post-reservation
    /// seq, creating a deterministic gap visible through the
    /// receiver's `OrderedSender::snapshot` and
    /// `/v1/{receiver}.inbound_ordering`.
    ///
    /// Test/demo only. Underscore-prefixed; production code must not
    /// use this. The port computation matches the one used by normal
    /// Python `.broadcast()` / `.call_one()` sends, so the gap is
    /// observable without any extra plumbing.
    #[pyo3(name = "_debug_skip_next_ordering_seq")]
    fn debug_skip_next_ordering_seq(&self, receiver: &PyActorAddr, count: u64) {
        use crate::actor::PythonMessage;
        let port_addr = receiver
            .inner
            .port_addr(hyperactor::Port::handler::<PythonMessage>());
        self.inner.debug_skip_next_ordering_seq(&port_addr, count);
    }

    /// Producer write-side for the mesh `execution` field: `_Actor.handle`
    /// calls these around the real user-method invocation. `_execution_start`
    /// returns the in-flight token; `_execution_finish` ends it. When this
    /// instance has no tracker (root-client / `From`-built), start returns
    /// the `0` no-op sentinel and finish ignores it (PE-4).
    fn _execution_start(&self, name: String) -> u64 {
        match &self.execution_tracker {
            Some(tracker) => tracker.start(name),
            None => 0,
        }
    }

    fn _execution_finish(&self, token: u64) {
        if let Some(tracker) = &self.execution_tracker {
            tracker.finish(token);
        }
    }
}

/// Stop the root client, wait for terminal status, destroy its proc so the
/// remaining actors there stop too, and flush the proc's gateway.
///
/// The flush needs the proc's transports to still be serving, so host
/// shutdown calls this after child drain and before transport teardown.
pub(crate) async fn shutdown_root_client(
    instance: &Instance<PythonActor>,
    reason: String,
    flush_timeout: Duration,
) {
    let actor_id = instance.self_addr().clone();
    let mut proc = instance.proc().clone();
    let mut status = instance.status();
    // The caller's budget bounds child cleanup, capped so exit stays prompt
    // for callers with a generous flush timeout.
    let child_timeout = flush_timeout.min(DEFAULT_STOP_CHILDREN_TIMEOUT);
    instance.set_stop_children_timeout(child_timeout);
    if let Err(error) = instance.stop(&reason) {
        tracing::warn!(%actor_id, %error, "stop_and_wait: stop failed");
    } else {
        // The serving loop finishes its current work, publishes `Stopping`,
        // stops children within `child_timeout`, and then publishes terminal.
        // Each phase is bounded, and the flush runs either way because it is
        // best-effort.
        let child_stop_started =
            |s: &ActorStatus| matches!(s, ActorStatus::Stopping(_)) || s.is_terminal();
        let terminal_wait = child_timeout + Duration::from_millis(100);
        if tokio::time::timeout(flush_timeout, status.wait_for(child_stop_started))
            .await
            .is_err()
        {
            tracing::warn!(%actor_id, ?flush_timeout, "stop_and_wait: timed out waiting for child stop to start");
        } else if tokio::time::timeout(terminal_wait, status.wait_for(|s| s.is_terminal()))
            .await
            .is_err()
        {
            tracing::warn!(%actor_id, ?terminal_wait, "stop_and_wait: timed out waiting for terminal status");
        }
    }
    // Actors co-located with the root client live on its proc, which host
    // shutdown does not destroy in process mode. Stop them so they can run
    // cleanup before the process exits. The outer bound matches the inner
    // one, so if an actor is still cleaning up when it expires, the rest of
    // `destroy_and_wait` is skipped: aborting that actor, draining the
    // supervision coordinator and its own flush. The flush below still runs.
    if tokio::time::timeout(child_timeout, proc.destroy_and_wait(child_timeout, &reason))
        .await
        .is_err()
    {
        tracing::warn!(%actor_id, ?child_timeout, "stop_and_wait: timed out stopping co-located actors");
    }
    // `destroy_and_wait` ends by flushing this same gateway. This second
    // flush only matters when the `child_timeout` bound above expires first
    // and cancels `destroy_and_wait` before that flush; otherwise there is
    // typically nothing left to flush and it returns at once.
    // TODO: Remove this flush, and the outer bound above, once
    // `destroy_and_wait` keeps its whole teardown, flush included, within
    // the timeout it is given.
    match tokio::time::timeout(flush_timeout, proc.flush()).await {
        Ok(Err(error)) => {
            tracing::warn!(%actor_id, %error, "stop_and_wait: flush failed");
        }
        Err(_elapsed) => {
            tracing::warn!(%actor_id, "stop_and_wait: flush timed out");
        }
        Ok(Ok(())) => {}
    }
}

impl PyInstance {
    pub fn into_instance(self) -> Instance<PythonActor> {
        self.inner
    }

    /// Inject the per-actor execution tracker. Called when the actor's own
    /// `PyInstance` is first created (see `PythonActor::ensure_py_instance`).
    pub(crate) fn set_execution_tracker(&mut self, tracker: Arc<ExecutionTracker>) {
        self.execution_tracker = Some(tracker);
    }
}

impl<I: context::Actor<A = PythonActor>> From<I> for PyInstance {
    fn from(ins: I) -> Self {
        PyInstance {
            inner: ins.instance().clone_for_py(),
            proc_mesh: None,
            controller_controller: None,
            rank: PyPoint::new(0, Extent::unity().into()),
            children: None,
            name: "root".to_string(),
            actor_class: None,
            creator: None,
            mock_tensor_engine_factory: None,
            execution_tracker: None,
        }
    }
}

#[pyclass(name = "Context", module = "monarch._src.actor.actor_mesh")]
pub struct PyContext {
    instance: Py<PyInstance>,
    rank: Point,
    /// Cloneable handle to a span carrying the actor's recording key.
    /// When entered, events emitted under this span are captured by
    /// the per-actor flight recorder. `None` for bootstrap/client
    /// contexts that are not actor handler execution paths.
    recording_span: Option<tracing::Span>,
    /// Telemetry id of the message being handled, if any.
    message_id: Option<u64>,
}

#[pymethods]
impl PyContext {
    #[getter]
    fn actor_instance(&self) -> &Py<PyInstance> {
        &self.instance
    }

    #[getter]
    fn message_rank(&self) -> PyPoint {
        self.rank.clone().into()
    }

    #[getter]
    fn _message_id(&self) -> Option<u64> {
        self.message_id
    }

    #[staticmethod]
    fn _root_client_context(py: Python<'_>) -> PyResult<PyContext> {
        let _guard = runtime::get_tokio_runtime().enter();
        let instance: PyInstance = root_client_actor(py).into();
        Ok(PyContext {
            instance: instance.into_pyobject(py)?.into(),
            rank: Extent::unity().point_of_rank(0).unwrap(),
            recording_span: None,
            message_id: None,
        })
    }

    /// Create a context from an existing instance.
    /// This is used when the root client was bootstrapped via bootstrap_host()
    /// instead of the default bootstrap_client().
    #[staticmethod]
    fn _from_instance(py: Python<'_>, instance: PyInstance) -> PyResult<PyContext> {
        Ok(PyContext {
            instance: instance.into_pyobject(py)?.into(),
            rank: Extent::unity().point_of_rank(0).unwrap(),
            recording_span: None,
            message_id: None,
        })
    }
}

impl PyContext {
    pub(crate) fn new<T: hyperactor::actor::Actor>(
        cx: &hyperactor::Context<T>,
        instance: Py<PyInstance>,
    ) -> PyContext {
        Self::from_parts(
            instance,
            cx.cast_point(),
            Some(cx.recording_span()),
            cx.headers()
                .get(hyperactor::mailbox::headers::TELEMETRY_MESSAGE_ID),
        )
    }

    pub(crate) fn from_parts(
        instance: Py<PyInstance>,
        rank: Point,
        recording_span: Option<tracing::Span>,
        message_id: Option<u64>,
    ) -> PyContext {
        PyContext {
            instance,
            rank,
            recording_span,
            message_id,
        }
    }

    /// The actor's recording span, if this context is an actor handler
    /// execution path. Used by `forward_to_tracing` to enter the
    /// recording scope on the asyncio thread so that log events are
    /// captured in the flight recorder.
    pub(crate) fn recording_span(&self) -> Option<&tracing::Span> {
        self.recording_span.as_ref()
    }

    /// Best-effort `(actor_id, actor_name)` for log attribution.
    pub(crate) fn actor_identity(&self, py: Python<'_>) -> Option<(String, String)> {
        let inst = self.instance.try_borrow(py).ok()?;
        let addr = inst.self_addr();
        Some((addr.to_string(), addr.log_name().to_string()))
    }

    /// Test-only: build a PyContext with a chosen recording span.
    /// Uses the root client actor for the instance field (the test
    /// only exercises the recording_span extraction path).
    #[doc(hidden)]
    pub fn for_test(py: Python<'_>, recording_span: Option<tracing::Span>) -> PyResult<PyContext> {
        let mut ctx = Self::_root_client_context(py)?;
        ctx.recording_span = recording_span;
        Ok(ctx)
    }
}

pub fn register_python_bindings(hyperactor_mod: &Bound<'_, PyModule>) -> PyResult<()> {
    hyperactor_mod.add_class::<PyInstance>()?;
    hyperactor_mod.add_class::<PyContext>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use hyperactor::Proc;

    use super::*;
    use crate::runtime::GilSite;
    use crate::runtime::monarch_with_gil_blocking;

    #[tokio::test]
    async fn actor_identity_returns_id_and_name_and_handles_mutable_borrow() {
        pyo3::Python::initialize();
        let proc = Proc::isolated();
        let instance = proc
            .actor_instance::<PythonActor>("identity_actor")
            .unwrap()
            .instance;
        let expected_id = instance.self_addr().to_string();
        let expected_name = instance.self_addr().log_name().to_string();

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let py_inst = Py::new(py, PyInstance::from(instance)).unwrap();
            let ctx = PyContext::from_parts(
                py_inst,
                Extent::unity().point_of_rank(0).unwrap(),
                None,
                None,
            );
            assert_eq!(ctx.actor_identity(py), Some((expected_id, expected_name)));

            let _mut_guard = ctx.instance.borrow_mut(py);
            assert!(ctx.actor_identity(py).is_none());
        });
    }
}
