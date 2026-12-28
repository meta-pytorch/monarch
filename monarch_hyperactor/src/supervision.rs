/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Python-facing supervision boundary. `SupervisionError`'s
//! pyclass shape is unchanged by the mesh-name plumbing in this
//! diff; any rendered improvement users see in the Python
//! exception comes from the upstream `Display` chain once mesh
//! name and Python-class `display_name` are populated by their
//! producer sites.

use async_trait::async_trait;
use hyperactor::Instance;
use hyperactor::actor::AbortReason;
use hyperactor::actor::ActorErrorKind;
use hyperactor::actor::ActorStatus;
use hyperactor::actor::TypedError;
use hyperactor::monitor::MonitorFailure;
use hyperactor::supervision::ActorSupervisionEvent;
use hyperactor::supervision::SupervisionObservation;
use hyperactor_mesh::supervision::MeshFailure;
use hyperactor_mesh::supervision::ProcFailure;
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyBaseException;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use serde::Deserialize;
use serde::Serialize;
use serde_multipart::Part;
use typeuri::Named;

use crate::actor::PythonActor;
use crate::buffers::FrozenBuffer;
use crate::pickle::unpickle;

/// A pickled Python exception, the typed cause of an actor's failure.
#[derive(Clone, Debug, Serialize, Deserialize, Named, PartialEq)]
pub struct PickledException(pub Part);
wirevalue::register_type!(PickledException);

/// The pickled `ActorError` that killed the actor at the root of `event`, if
/// a Python exception killed it.
fn root_exception(event: &ActorSupervisionEvent) -> Option<PickledException> {
    let root = event.caused_by();
    match root.actor_status.error() {
        Some(ActorErrorKind::Aborted(AbortReason::Error(error)))
            if error.error.is::<PickledException>() =>
        {
            error
                .error
                .deserialized()
                .inspect_err(|error| {
                    tracing::warn!(
                        actor_id = %root.actor_id,
                        %error,
                        "supervision error: cannot decode the actor's pickled exception",
                    );
                })
                .ok()
        }
        _ => None,
    }
}

fn unpickle_actor_error(
    py: Python<'_>,
    PickledException(payload): PickledException,
) -> PyResult<Bound<'_, PyAny>> {
    unpickle(
        py,
        FrozenBuffer {
            inner: payload.into_bytes(),
        },
    )
}

fn python_event(mut event: ActorSupervisionEvent) -> ActorSupervisionEvent {
    if let Some(observation) = event.observation.take() {
        let target = match observation {
            SupervisionObservation::LinkLost(target) => {
                let message = match event.actor_status.error() {
                    Some(ActorErrorKind::UnhandledSupervisionEvent(_)) => {
                        "supervision liveness failed".to_string()
                    }
                    _ => format!("supervision liveness failed: {event}"),
                };
                event.actor_status = ActorStatus::generic_failure(message);
                target
            }
            SupervisionObservation::ProcLinkLost(target) => {
                event.actor_status =
                    ActorStatus::generic_failure("proc supervision liveness failed");
                target
            }
            SupervisionObservation::RequestFailed(target) => target,
        };
        event.actor_id = target.actor_id;
        event.display_name = target.display_name;
        event.transparent = false;
    }
    if event.actor_status.is_stopped() {
        if let Some(cause) = event.take_stop_cause() {
            let cause = python_event(*cause);
            if event.transparent && cause.actor_status.is_stopped() {
                return cause;
            }
            event = event.with_stop_cause(Some(Box::new(cause)));
        }
        return event;
    }
    event.actor_status = match event.actor_status {
        ActorStatus::Failed(error) => match *error {
            ActorErrorKind::UnhandledSupervisionEvent(cause) => {
                if event.transparent && cause.is_error() {
                    return python_event(*cause);
                }
                ActorStatus::failed(ActorErrorKind::UnhandledSupervisionEvent(Box::new(
                    python_event(*cause),
                )))
            }
            ActorErrorKind::ErrorDuringHandlingSupervision(message, cause) => {
                ActorStatus::failed(ActorErrorKind::ErrorDuringHandlingSupervision(
                    message,
                    Box::new(python_event(*cause)),
                ))
            }
            error => ActorStatus::failed(error),
        },
        status => status,
    };
    event
}

/// Trait for types that can provide supervision events.
///
/// This trait abstracts the supervision functionality, allowing endpoint
/// operations to work with any type that can monitor actor health without
/// depending on the full ActorMesh interface.
#[async_trait]
pub trait Supervisable: Send + Sync {
    /// Wait for the next supervision event indicating an actor failure.
    ///
    /// Returns `Some(PyErr)` if a supervision failure is detected,
    /// or `None` if supervision is not available or the mesh is healthy.
    async fn supervision_event(&self, instance: &Instance<PythonActor>) -> Option<PyErr>;
}

/// A supervision failure: an actor that a call or mesh depends on failed,
/// stopped, or could not be reached.
///
/// Subclasses name what Monarch observed: `ActorFailedError`,
/// `ProcessExitedError`, `ActorUnreachableError`, `ActorGoneError`, and
/// `ActorStoppedError`. This class itself covers the remaining failures.
/// `endpoint` names the endpoint whose call failed, if any.
///
/// When a Python exception killed the actor at the root of the failure,
/// `__cause__` is its `ActorError`; otherwise there is no cause.
///
/// Constructor arguments are positional and are kept as the exception's
/// `args`, so every subclass and field survives pickling.
#[pyclass(
    name = "SupervisionError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = PyRuntimeError,
    subclass,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct SupervisionError {
    #[pyo3(get)]
    pub endpoint: Option<String>,
    pub message: String,
}

#[pymethods]
impl SupervisionError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> Self {
        SupervisionError { endpoint, message }
    }

    fn __str__(&self) -> String {
        if let Some(ep) = &self.endpoint {
            format!("Endpoint call {} failed, {}", ep, self.message)
        } else {
            self.message.clone()
        }
    }

    fn __repr__(slf: &Bound<'_, Self>) -> PyResult<String> {
        let name = slf.get_type().name()?;
        let this = slf.borrow();
        Ok(match &this.endpoint {
            Some(ep) => format!("{}(endpoint='{}', '{}')", name, ep, this.message),
            None => format!("{}('{}')", name, this.message),
        })
    }
}

impl SupervisionError {
    /// The error for `failure`; see [`PyMeshFailure::error`].
    // Not From<MeshFailure> because the return type needs to be PyErr.
    pub(crate) fn new_err_from(py: Python<'_>, failure: MeshFailure) -> PyErr {
        PyErr::from_value(
            PyMeshFailure::new(failure)
                .error(py)
                .into_bound(py)
                .into_any(),
        )
    }

    /// Set the endpoint on a PyErr containing a SupervisionError.
    ///
    /// If the error is a SupervisionError, returns a new error of the same
    /// class, arguments, and cause, with `endpoint` set. If not a
    /// SupervisionError, returns the original error.
    pub fn set_endpoint_on_err(py: Python<'_>, err: PyErr, endpoint: String) -> PyErr {
        let value = err.value(py);
        let Ok(supervision_err) = value.extract::<SupervisionError>() else {
            return err;
        };
        let args = value
            .getattr("args")
            .and_then(|args| Ok(args.cast_into::<PyTuple>()?))
            .expect("exception args must be a tuple");
        let mut rebuilt = vec![
            supervision_err.message.into_py_any(py).unwrap(),
            endpoint.into_py_any(py).unwrap(),
        ];
        rebuilt.extend(args.iter().skip(2).map(Bound::unbind));
        let rebuilt = value
            .get_type()
            .call1(PyTuple::new(py, rebuilt).unwrap())
            .expect("supervision error classes must accept their own args");
        let rebuilt = PyErr::from_value(rebuilt);
        rebuilt.set_cause(py, err.cause(py));
        rebuilt
    }
}

/// The actor's own code failed: a Python exception escaped it and killed it.
/// `__cause__` is the `ActorError` that carries the exception.
///
/// Contrast `ActorError` raised by itself: an endpoint raised, the exception
/// went back to that one caller, and the actor still runs. `ActorFailedError`
/// means the actor is dead, so every call to it fails, and retrying cannot
/// succeed.
#[pyclass(
    name = "ActorFailedError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = SupervisionError,
    subclass
)]
pub struct ActorFailedError;

#[pymethods]
impl ActorFailedError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> PyClassInitializer<Self> {
        PyClassInitializer::from(SupervisionError::new(message, endpoint)).add_subclass(Self)
    }
}

/// The actor's `__supervise__` raised while it handled a failure of one of its
/// children. The report includes both the error and the child's failure.
#[pyclass(
    name = "SupervisionHandlerError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = ActorFailedError
)]
pub struct SupervisionHandlerError;

#[pymethods]
impl SupervisionHandlerError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> PyClassInitializer<Self> {
        ActorFailedError::new(message, endpoint).add_subclass(Self)
    }
}

/// The process that hosted the actor exited, and its host observed how.
///
/// `signal` is set if a signal killed the process; `core_dumped` tells
/// whether it dumped core. Otherwise `exit_code` is the process's nonzero exit
/// code. Monarch does not attribute the exit: SIGKILL, for example, may come
/// from the kernel's out-of-memory killer, a scheduler preemption, or an
/// explicit kill.
#[pyclass(
    name = "ProcessExitedError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = SupervisionError
)]
pub struct ProcessExitedError {
    #[pyo3(get)]
    exit_code: Option<i32>,
    #[pyo3(get)]
    signal: Option<i32>,
    #[pyo3(get)]
    core_dumped: bool,
}

#[pymethods]
impl ProcessExitedError {
    #[new]
    #[pyo3(signature = (message, endpoint, exit_code, signal, core_dumped, /))]
    fn new(
        message: String,
        endpoint: Option<String>,
        exit_code: Option<i32>,
        signal: Option<i32>,
        core_dumped: bool,
    ) -> PyClassInitializer<Self> {
        PyClassInitializer::from(SupervisionError::new(message, endpoint)).add_subclass(Self {
            exit_code,
            signal,
            core_dumped,
        })
    }
}

/// Monarch lost contact with the process that hosts the actor.
///
/// Either the process did not answer status requests in time, the supervision
/// link to it stopped delivering keepalives, or its host stopped reporting its
/// status. Monarch does not know whether the process is still running: it may
/// be frozen, its host may be down, or the network may be partitioned.
/// Monarch's runtime, not the actor's message handlers, answers these
/// requests, so an actor that is busy in a long-running handler is not, by
/// itself, reported as unreachable. A process that Monarch observed exiting
/// is reported as `ProcessExitedError` instead.
#[pyclass(
    name = "ActorUnreachableError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = SupervisionError
)]
pub struct ActorUnreachableError;

#[pymethods]
impl ActorUnreachableError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> PyClassInitializer<Self> {
        PyClassInitializer::from(SupervisionError::new(message, endpoint)).add_subclass(Self)
    }
}

/// The actor's process answered, but has no such actor: it was never spawned
/// there, or it is gone and its record was dropped.
#[pyclass(
    name = "ActorGoneError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = SupervisionError
)]
pub struct ActorGoneError;

#[pymethods]
impl ActorGoneError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> PyClassInitializer<Self> {
        PyClassInitializer::from(SupervisionError::new(message, endpoint)).add_subclass(Self)
    }
}

/// The actor stopped without failing: it, its mesh, or its process was
/// stopped, so calls to it cannot complete.
#[pyclass(
    name = "ActorStoppedError",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    extends = SupervisionError
)]
pub struct ActorStoppedError;

#[pymethods]
impl ActorStoppedError {
    #[new]
    #[pyo3(signature = (message, endpoint=None, /))]
    fn new(message: String, endpoint: Option<String>) -> PyClassInitializer<Self> {
        PyClassInitializer::from(SupervisionError::new(message, endpoint)).add_subclass(Self)
    }
}

/// The Python class of a supervision failure, by what Monarch observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureClass {
    Generic,
    ActorFailed,
    SupervisionHandler,
    ProcessExited {
        exit_code: Option<i32>,
        signal: Option<i32>,
        core_dumped: bool,
    },
    ActorUnreachable,
    ActorGone,
    ActorStopped,
}

/// What Monarch observed at the root of the event. Follows the path that
/// [`ActorSupervisionEvent::caused_by`] walks, but stops at a lost supervision
/// link, which `python_event` reports in place of the event's status. Must run
/// before `python_event`, which erases the observation.
impl From<&ActorSupervisionEvent> for FailureClass {
    fn from(event: &ActorSupervisionEvent) -> Self {
        match &event.observation {
            Some(SupervisionObservation::LinkLost(_) | SupervisionObservation::ProcLinkLost(_)) => {
                return Self::ActorUnreachable;
            }
            Some(SupervisionObservation::RequestFailed(_)) | None => {}
        }
        match (&event.actor_status, event.cause()) {
            (ActorStatus::Stopped(_), Some(cause)) => cause.into(),
            (status, _) => status.into(),
        }
    }
}

impl From<&ActorStatus> for FailureClass {
    fn from(status: &ActorStatus) -> Self {
        match status {
            ActorStatus::Failed(kind) => kind.as_ref().into(),
            ActorStatus::Stopped(_) => Self::ActorStopped,
            ActorStatus::Unknown
            | ActorStatus::Created
            | ActorStatus::Initializing
            | ActorStatus::Client
            | ActorStatus::Idle
            | ActorStatus::Processing(..)
            | ActorStatus::Stopping(_) => Self::Generic,
        }
    }
}

impl From<&ActorErrorKind> for FailureClass {
    fn from(kind: &ActorErrorKind) -> Self {
        match kind {
            ActorErrorKind::UnhandledSupervisionEvent(cause) => cause.as_ref().into(),
            ActorErrorKind::ErrorDuringHandlingSupervision(..) => Self::SupervisionHandler,
            ActorErrorKind::External(error) => error.into(),
            ActorErrorKind::Aborted(AbortReason::Error(error))
                if error.error.is::<PickledException>() =>
            {
                Self::ActorFailed
            }
            ActorErrorKind::SyntheticSupervision(synthetic) => synthetic.failure.as_ref().into(),
            ActorErrorKind::Generic(_)
            | ActorErrorKind::Aborted(AbortReason::Error(_) | AbortReason::Message(_))
            | ActorErrorKind::SignalChannelClosed => Self::Generic,
        }
    }
}

impl From<&TypedError> for FailureClass {
    fn from(error: &TypedError) -> Self {
        let Ok(failure) = error.decode_or_generic::<ProcFailure>() else {
            return Self::Generic;
        };
        match failure {
            ProcFailure::Exited { code, .. } => Self::ProcessExited {
                exit_code: Some(code),
                signal: None,
                core_dumped: false,
            },
            ProcFailure::Killed {
                signal,
                core_dumped,
                ..
            } => Self::ProcessExited {
                exit_code: None,
                signal: Some(signal),
                core_dumped,
            },
            ProcFailure::Unreachable { .. } => Self::ActorUnreachable,
        }
    }
}

impl From<&MonitorFailure> for FailureClass {
    fn from(failure: &MonitorFailure) -> Self {
        match failure {
            MonitorFailure::StatusRequestTimedOut { .. }
            | MonitorFailure::StatusReplyClosed { .. }
            | MonitorFailure::DeliveryProgressRequestTimedOut { .. } => Self::ActorUnreachable,
            MonitorFailure::ActorGone { .. } => Self::ActorGone,
            MonitorFailure::ActorStopped { .. } => Self::ActorStopped,
            MonitorFailure::ActorFailed { status, .. } => status.into(),
            MonitorFailure::DeliveryProgressStalled { .. }
            | MonitorFailure::MonitorStopped { .. } => Self::Generic,
        }
    }
}

impl FailureClass {
    /// The Python exception for this failure, reported as `message`.
    fn into_err(self, message: String) -> PyErr {
        let endpoint: Option<String> = None;
        match self {
            FailureClass::Generic => PyErr::new::<SupervisionError, _>((message, endpoint)),
            FailureClass::ActorFailed => PyErr::new::<ActorFailedError, _>((message, endpoint)),
            FailureClass::SupervisionHandler => {
                PyErr::new::<SupervisionHandlerError, _>((message, endpoint))
            }
            FailureClass::ProcessExited {
                exit_code,
                signal,
                core_dumped,
            } => PyErr::new::<ProcessExitedError, _>((
                message,
                endpoint,
                exit_code,
                signal,
                core_dumped,
            )),
            FailureClass::ActorUnreachable => {
                PyErr::new::<ActorUnreachableError, _>((message, endpoint))
            }
            FailureClass::ActorGone => PyErr::new::<ActorGoneError, _>((message, endpoint)),
            FailureClass::ActorStopped => PyErr::new::<ActorStoppedError, _>((message, endpoint)),
        }
    }
}

// TODO: find out how to extend a Python exception and have internal data.
#[derive(Clone, Debug)]
#[pyclass(
    name = "MeshFailure",
    module = "monarch._rust_bindings.monarch_hyperactor.supervision",
    from_py_object
)]
pub struct PyMeshFailure {
    pub inner: MeshFailure,
    class: FailureClass,
}

impl PyMeshFailure {
    pub fn new(mut failure: MeshFailure) -> Self {
        let class = FailureClass::from(&failure.event);
        failure.event = python_event(failure.event);
        Self {
            inner: failure,
            class,
        }
    }
}

impl From<MeshFailure> for PyMeshFailure {
    fn from(failure: MeshFailure) -> Self {
        Self::new(failure)
    }
}

impl std::fmt::Display for PyMeshFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "MeshFailure(mesh_name={}, crashed_ranks={:?}, event={})",
            self.inner
                .actor_mesh_name
                .clone()
                .unwrap_or("<none>".into()),
            self.inner.crashed_ranks,
            self.inner.event
        )
    }
}

#[pymethods]
impl PyMeshFailure {
    // TODO: store and return the mesh object.
    #[getter]
    fn mesh(&self) {}

    #[getter]
    fn mesh_name(&self) -> String {
        self.inner
            .actor_mesh_name
            .clone()
            .unwrap_or("<none>".into())
    }

    #[getter]
    fn is_injected(&self) -> bool {
        self.inner.is_injected()
    }

    /// The `ActorError` for the Python exception that killed the actor at the
    /// root of this failure, or `None` if no Python exception killed it.
    #[getter]
    fn actor_error<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        root_exception(&self.inner.event)
            .map(|payload| unpickle_actor_error(py, payload))
            .transpose()
    }

    /// The `SupervisionError` for this failure: the exception that a call
    /// to the failed actor raises, of the subclass that names what Monarch
    /// observed. When a Python exception killed the actor at the root of the
    /// failure, its `__cause__` is that exception's `ActorError`.
    #[getter]
    fn error(&self, py: Python<'_>) -> Py<PyBaseException> {
        let err = self.class.into_err(self.report());
        if let Some(payload) = root_exception(&self.inner.event) {
            match unpickle_actor_error(py, payload) {
                Ok(actor_error) => err.set_cause(py, Some(PyErr::from_value(actor_error))),
                Err(error) => tracing::warn!(
                    actor_id = %self.inner.event.caused_by().actor_id,
                    %error,
                    "supervision error: cannot unpickle the actor's exception",
                ),
            }
        }
        err.into_value(py)
    }

    fn __repr__(&self) -> String {
        format!("{}", self)
    }

    fn report(&self) -> String {
        self.inner
            .event
            .failure_report()
            .unwrap_or_else(|| format!("{}", self.inner.event))
    }
}

pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    // Get the Python interpreter instance from the module
    let py = module.py();
    // Add the exception to the module using its type object
    module.add("SupervisionError", py.get_type::<SupervisionError>())?;
    module.add("ActorFailedError", py.get_type::<ActorFailedError>())?;
    module.add(
        "SupervisionHandlerError",
        py.get_type::<SupervisionHandlerError>(),
    )?;
    module.add("ProcessExitedError", py.get_type::<ProcessExitedError>())?;
    module.add(
        "ActorUnreachableError",
        py.get_type::<ActorUnreachableError>(),
    )?;
    module.add("ActorGoneError", py.get_type::<ActorGoneError>())?;
    module.add("ActorStoppedError", py.get_type::<ActorStoppedError>())?;
    module.add("MeshFailure", py.get_type::<PyMeshFailure>())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use hyperactor::Actor;
    use hyperactor::Proc;
    use hyperactor::ProcAddr;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::monitor::SyntheticSupervision;
    use hyperactor::supervision::SupervisionTarget;
    use hyperactor::testing::proc_supervison::ProcSupervisionCoordinator;

    use super::*;

    fn event(name: &str, status: ActorStatus) -> ActorSupervisionEvent {
        ActorSupervisionEvent::new(
            ProcAddr::singleton(ChannelAddr::Local(0), "test_proc").actor_addr(name),
            Some(name.to_string()),
            status,
            None,
        )
    }

    fn unhandled(
        name: &str,
        cause: ActorSupervisionEvent,
        transparent: bool,
    ) -> ActorSupervisionEvent {
        let mut result = event(
            name,
            ActorStatus::failed(ActorErrorKind::UnhandledSupervisionEvent(Box::new(cause))),
        );
        result.transparent = transparent;
        result
    }

    #[tokio::test]
    async fn python_view_preserves_rust_user_actor() {
        #[derive(Debug)]
        struct RustParent;

        #[async_trait]
        impl Actor for RustParent {
            async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
                this.spawn(RustChild);
                Ok(())
            }
        }

        #[derive(Debug)]
        struct RustChild;

        #[async_trait]
        impl Actor for RustChild {
            async fn init(&mut self, _this: &Instance<Self>) -> anyhow::Result<()> {
                anyhow::bail!("child failed")
            }
        }

        let proc = Proc::isolated();
        let (mut events, _coordinator) = ProcSupervisionCoordinator::set(&proc).await.unwrap();
        let parent = proc.spawn(RustParent);
        let raw = tokio::time::timeout(std::time::Duration::from_secs(30), events.recv())
            .await
            .unwrap();
        assert_eq!(raw.actor_id, parent.actor_addr().clone());
        assert!(!raw.transparent);
        assert_eq!(python_event(raw.clone()), raw);
        let Some(ActorErrorKind::UnhandledSupervisionEvent(child)) = raw.actor_status.error()
        else {
            panic!("expected the Rust parent's failure: {raw}");
        };
        assert!(!child.transparent);
        assert_eq!(
            child.actor_status,
            ActorStatus::generic_failure("initialization error: child failed")
        );
    }

    #[test]
    fn failure_class_names_the_root_condition() {
        let leaf = |status| unhandled("parent", event("leaf", status), false);
        let addr = event("leaf", ActorStatus::Idle).actor_id;
        let synthetic = |failure| {
            ActorStatus::failed(ActorErrorKind::SyntheticSupervision(Box::new(
                SyntheticSupervision::new(addr.clone(), failure),
            )))
        };
        let target = SupervisionTarget {
            actor_id: addr.clone(),
            display_name: None,
        };
        let pickled = PickledException(Part::from(bytes::Bytes::from_static(b"pickled")));
        let cases = [
            (
                leaf(ActorStatus::generic_failure("keepalive"))
                    .with_observation(Some(SupervisionObservation::LinkLost(target.clone()))),
                FailureClass::ActorUnreachable,
            ),
            (
                leaf(ActorStatus::generic_failure("liveness"))
                    .with_observation(Some(SupervisionObservation::ProcLinkLost(target))),
                FailureClass::ActorUnreachable,
            ),
            (
                leaf(synthetic(MonitorFailure::StatusRequestTimedOut {
                    actor_id: addr.clone(),
                    timeout_millis: 20000,
                })),
                FailureClass::ActorUnreachable,
            ),
            (
                leaf(synthetic(MonitorFailure::ActorGone {
                    actor_id: addr.clone(),
                })),
                FailureClass::ActorGone,
            ),
            (
                leaf(synthetic(MonitorFailure::DeliveryProgressStalled {
                    actor_id: addr.clone(),
                    from: addr.clone(),
                    largest_sent: 2,
                    largest_dequeueable: 1,
                    timeout: std::time::Duration::from_secs(1),
                })),
                FailureClass::Generic,
            ),
            (
                leaf(ActorStatus::external_failure(
                    "killed",
                    &ProcFailure::Killed {
                        signal: 9,
                        core_dumped: false,
                        stderr_tail: vec![],
                    },
                )),
                FailureClass::ProcessExited {
                    exit_code: None,
                    signal: Some(9),
                    core_dumped: false,
                },
            ),
            (
                leaf(ActorStatus::external_failure(
                    "exited",
                    &ProcFailure::Exited {
                        code: 3,
                        stderr_tail: vec![],
                    },
                )),
                FailureClass::ProcessExited {
                    exit_code: Some(3),
                    signal: None,
                    core_dumped: false,
                },
            ),
            (
                leaf(ActorStatus::external_failure(
                    "host unreachable",
                    &ProcFailure::Unreachable {
                        timeout: std::time::Duration::from_secs(1),
                    },
                )),
                FailureClass::ActorUnreachable,
            ),
            (
                leaf(ActorStatus::failed(ActorErrorKind::Aborted(
                    AbortReason::Error(TypedError::new("raised", &pickled)),
                ))),
                FailureClass::ActorFailed,
            ),
            (
                leaf(ActorStatus::failed(ActorErrorKind::Aborted(
                    AbortReason::Message("reason".to_string()),
                ))),
                FailureClass::Generic,
            ),
            (
                event(
                    "parent",
                    ActorStatus::failed(ActorErrorKind::ErrorDuringHandlingSupervision(
                        "handler raised".to_string(),
                        Box::new(event("leaf", ActorStatus::generic_failure("boom"))),
                    )),
                ),
                FailureClass::SupervisionHandler,
            ),
            (
                event("leaf", ActorStatus::Stopped("stopped".to_string())),
                FailureClass::ActorStopped,
            ),
            (
                leaf(ActorStatus::generic_failure("boom")),
                FailureClass::Generic,
            ),
        ];
        for (event, class) in cases {
            assert_eq!(FailureClass::from(&event), class, "{event}");
        }
    }

    #[test]
    fn typed_error_decodes_structured_cause() {
        let failure = ProcFailure::Exited {
            code: 3,
            stderr_tail: vec!["last diagnostic".to_string()],
        };
        let status = ActorStatus::external_failure(failure.to_string(), &failure);
        let Some(ActorErrorKind::External(error)) = status.error() else {
            panic!("expected an external failure, got {status:?}");
        };
        assert_eq!(error.decode_or_generic::<ProcFailure>(), Ok(failure));
        assert_eq!(
            error.decode_or_generic::<PickledException>(),
            Err(ActorErrorKind::Generic(
                "the process this actor was running on exited with non-zero code 3\nstderr tail:\nlast diagnostic"
                    .to_string(),
            )),
        );
    }

    #[test]
    fn exception_abort_reports_its_message() {
        let payload = PickledException(Part::from(bytes::Bytes::from_static(b"pickled")));
        let child = event(
            "child",
            ActorStatus::failed(ActorErrorKind::Aborted(AbortReason::Error(
                TypedError::new(
                    "Actor call child.step failed: ValueError: boom\nTraceback",
                    &payload,
                ),
            ))),
        );
        assert_eq!(
            format!("{}", child),
            "Supervision event: actor child failed:\n\
             \x20 Actor call child.step failed: ValueError: boom\n\
             \x20 Traceback"
        );
        let report = unhandled("parent", child, false).failure_report().unwrap();
        assert_eq!(
            report,
            "The actor child and all its descendants have failed:\n\
             \x20 Actor call child.step failed: ValueError: boom\n\
             \x20 Traceback"
        );
    }

    #[test]
    fn root_exception_follows_unhandled_chain() {
        let payload = PickledException(Part::from(bytes::Bytes::from_static(b"pickled")));
        let leaf = event(
            "leaf",
            ActorStatus::failed(ActorErrorKind::Aborted(AbortReason::Error(
                TypedError::new("Actor call leaf.step failed: ValueError: boom", &payload),
            ))),
        );
        let chain = unhandled("parent", unhandled("proxy", leaf, true), false);
        assert_eq!(root_exception(&chain), Some(payload.clone()));
        assert_eq!(root_exception(&python_event(chain)), Some(payload));

        let aborted = event(
            "leaf",
            ActorStatus::failed(ActorErrorKind::Aborted("user requested".into())),
        );
        assert_eq!(root_exception(&unhandled("parent", aborted, false)), None);
        assert_eq!(
            root_exception(&event("leaf", ActorStatus::generic_failure("boom"))),
            None
        );
    }

    #[test]
    fn root_exception_skips_malformed_payload() {
        let payload = wirevalue::Any::serialize_with_encoding_as::<PickledException, _>(
            wirevalue::Encoding::Multipart,
            &ProcFailure::Unreachable {
                timeout: std::time::Duration::from_secs(1),
            },
        )
        .unwrap();
        let error = TypedError {
            message: "actor failed".to_string(),
            error: payload,
        };
        assert_eq!(
            error.decode_or_generic::<PickledException>(),
            Err(ActorErrorKind::Generic("actor failed".to_string())),
        );
        let leaf = event(
            "leaf",
            ActorStatus::failed(ActorErrorKind::Aborted(AbortReason::Error(error))),
        );
        assert_eq!(root_exception(&leaf), None);
    }

    #[test]
    fn python_view_preserves_user_supervision_chain() {
        let leaf = event("leaf", ActorStatus::generic_failure("leaf failed"));
        let expected = unhandled("user_parent", leaf.clone(), false);
        let raw = unhandled(
            "supervisor",
            unhandled(
                "worker",
                unhandled("user_parent", unhandled("inner_proxy", leaf, true), false),
                true,
            ),
            true,
        );
        let failure = MeshFailure {
            actor_mesh_name: Some("mesh".to_string()),
            event: raw.clone(),
            crashed_ranks: vec![2],
            reporting_controller: None,
        };
        let view = PyMeshFailure::from(failure.clone());
        assert_eq!(view.inner.event, expected);
        assert_eq!(view.inner.actor_mesh_name, failure.actor_mesh_name);
        assert_eq!(view.inner.crashed_ranks, failure.crashed_ranks);
        assert_eq!(failure.event, raw);
        assert!(failure.event.to_string().contains("inner_proxy"));
    }

    #[test]
    fn python_view_preserves_transparent_actors_own_errors_and_nonfailure_causes() {
        let stopped = event("child", ActorStatus::Stopped("done".to_string()));
        let declined = unhandled("internal_parent", stopped.clone(), true);
        assert_eq!(python_event(declined.clone()), declined);
        let raised = event(
            "internal_parent",
            ActorStatus::failed(ActorErrorKind::ErrorDuringHandlingSupervision(
                "handler failed".to_string(),
                Box::new(stopped),
            )),
        )
        .with_transparent(true);
        assert_eq!(
            python_event(unhandled("proxy", raised.clone(), true)),
            raised
        );
        assert_eq!(python_event(raised.clone()), raised);
        let own_error =
            event("proxy", ActorStatus::generic_failure("proxy failed")).with_transparent(true);
        assert_eq!(python_event(own_error.clone()), own_error);
        let stop_after_error = event("proxy", ActorStatus::Stopped("handled".to_string()))
            .with_transparent(true)
            .with_stop_cause(Some(Box::new(own_error)));
        assert_eq!(python_event(stop_after_error.clone()), stop_after_error);
    }

    #[test]
    fn python_view_derives_remote_stop_from_cause() {
        let child = event("remote_child", ActorStatus::Stopped("done".to_string()));
        let worker = event("worker", ActorStatus::Stopped("child stopped".to_string()))
            .with_transparent(true)
            .with_stop_cause(Some(Box::new(child.clone())));
        let raw = event(
            "supervisor",
            ActorStatus::Stopped("worker stopped".to_string()),
        )
        .with_transparent(true)
        .with_stop_cause(Some(Box::new(worker)));
        assert_eq!(python_event(raw.clone()), child);
        assert_eq!(raw.causal_chain().count(), 3);
        assert!(raw.to_string().contains("worker stopped"));
        let user_stop = event("user", ActorStatus::Stopped("handled".to_string()))
            .with_stop_cause(Some(Box::new(raw)));
        assert_eq!(python_event(user_stop.clone()).actor_id, user_stop.actor_id);
        assert_eq!(python_event(user_stop).cause(), Some(&child));
    }

    #[test]
    fn python_view_derives_lost_link_from_observation() {
        let target = SupervisionTarget {
            actor_id: event("remote_child", ActorStatus::Idle).actor_id,
            display_name: Some("remote_child".to_string()),
        };
        let monitor = event("keepalive", ActorStatus::generic_failure("link failed"));
        let raw = unhandled("supervisor", monitor.clone(), true)
            .with_observation(Some(SupervisionObservation::LinkLost(target.clone())));
        assert_eq!(
            python_event(raw.clone()),
            event(
                "remote_child",
                ActorStatus::generic_failure("supervision liveness failed")
            )
        );
        assert_eq!(raw.caused_by(), &monitor);

        let raw = monitor
            .clone()
            .with_observation(Some(SupervisionObservation::LinkLost(target)));
        assert_eq!(
            python_event(raw.clone()),
            event(
                "remote_child",
                ActorStatus::generic_failure(format!("supervision liveness failed: {monitor}"))
            )
        );
        assert_eq!(raw.actor_id, monitor.actor_id);
    }

    #[test]
    fn python_view_derives_lost_proc_link_from_observation() {
        let monitor = event("keepalive", ActorStatus::generic_failure("link failed"));
        let raw = monitor
            .clone()
            .with_observation(Some(SupervisionObservation::ProcLinkLost(
                SupervisionTarget {
                    actor_id: event("proc", ActorStatus::Idle).actor_id,
                    display_name: Some("proc".to_string()),
                },
            )));
        assert_eq!(
            python_event(raw.clone()),
            event(
                "proc",
                ActorStatus::generic_failure("proc supervision liveness failed")
            )
        );
        assert_eq!(raw.actor_id, monitor.actor_id);
    }

    #[test]
    fn python_view_derives_failed_request_from_observation() {
        let raw = event(
            "supervisor",
            ActorStatus::generic_failure("request rejected"),
        )
        .with_observation(Some(SupervisionObservation::RequestFailed(
            SupervisionTarget {
                actor_id: event("requested", ActorStatus::Idle).actor_id,
                display_name: Some("requested".to_string()),
            },
        )));
        assert_eq!(
            python_event(raw.clone()),
            event(
                "requested",
                ActorStatus::generic_failure("request rejected")
            )
        );
        assert_eq!(raw.display_name.as_deref(), Some("supervisor"));
        assert_eq!(raw.causal_chain().count(), 1);
    }
}
