/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::time::Duration;

use anyhow::Result;
use hyperactor::Client;
use hyperactor::ProcId;
use hyperactor::RemoteMessage;
use hyperactor::channel::ChannelAddr;
use hyperactor::id::Label;
use hyperactor::id::Uid;
use hyperactor::mailbox::PortReceiver;
use hyperactor::proc::Proc;
use monarch_types::PickledPyObject;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyList;
use pyo3::types::PyType;

use crate::actor::ActorKind;
use crate::actor::PythonActor;
use crate::actor::PythonActorHandle;
use crate::runtime::signal_safe_block_on;

#[pyclass(
    frozen,
    name = "Uid",
    module = "monarch._rust_bindings.monarch_hyperactor.proc",
    from_py_object
)]
#[derive(Clone)]
pub struct PyUid {
    inner: Uid,
}

#[pymethods]
impl PyUid {
    #[staticmethod]
    fn anonymous() -> Self {
        Self {
            inner: Uid::anonymous(),
        }
    }

    #[staticmethod]
    #[pyo3(signature = (label=None))]
    fn instance(label: Option<&str>) -> PyResult<Self> {
        Ok(Self {
            inner: match label {
                Some(label) => Uid::instance(Label::new(label).map_err(|error| {
                    PyValueError::new_err(format!("invalid uid label: {error}"))
                })?),
                None => Uid::anonymous(),
            },
        })
    }

    #[staticmethod]
    #[pyo3(signature = (value, label=None))]
    fn instance_from_value(value: u64, label: Option<&str>) -> PyResult<Self> {
        Ok(Self {
            inner: Uid::instance_from_value(
                value,
                label.map(Label::new).transpose().map_err(|error| {
                    PyValueError::new_err(format!("invalid uid label: {error}"))
                })?,
            ),
        })
    }

    #[staticmethod]
    fn from_string(uid: &str) -> PyResult<Self> {
        Ok(Self {
            inner: uid
                .parse()
                .map_err(|error| PyValueError::new_err(format!("invalid uid: {error}")))?,
        })
    }

    #[getter]
    fn label(&self) -> Option<String> {
        self.inner.label().map(ToString::to_string)
    }

    #[getter]
    fn is_instance(&self) -> bool {
        matches!(&self.inner, Uid::Instance(..))
    }

    #[getter]
    fn is_singleton(&self) -> bool {
        matches!(&self.inner, Uid::Singleton(..))
    }

    #[getter]
    fn instance_value(&self) -> Option<u64> {
        self.inner.instance_value()
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __hash__(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.inner.hash(&mut hasher);
        hasher.finish()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> PyResult<bool> {
        Ok(other
            .extract::<PyRef<'_, PyUid>>()
            .is_ok_and(|other| self.inner == other.inner))
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<(Bound<'py, PyAny>, (String,))> {
        Ok((slf.getattr("from_string")?, (slf.borrow().__str__(),)))
    }
}

#[pyclass(
    frozen,
    name = "ProcId",
    module = "monarch._rust_bindings.monarch_hyperactor.proc",
    from_py_object
)]
#[derive(Clone)]
pub struct PyProcId {
    pub(crate) inner: ProcId,
}

#[pymethods]
impl PyProcId {
    #[new]
    fn new(uid: PyRef<'_, PyUid>) -> Self {
        Self {
            inner: ProcId::new(uid.inner.clone(), None),
        }
    }

    #[staticmethod]
    fn from_string(proc_id: &str) -> PyResult<Self> {
        Ok(Self {
            inner: proc_id
                .parse()
                .map_err(|error| PyValueError::new_err(format!("invalid proc id: {error}")))?,
        })
    }

    #[getter]
    fn uid(&self) -> PyUid {
        PyUid {
            inner: self.inner.uid().clone(),
        }
    }

    #[getter]
    fn label(&self) -> Option<String> {
        self.inner.label().map(ToString::to_string)
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __hash__(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.inner.hash(&mut hasher);
        hasher.finish()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> PyResult<bool> {
        Ok(other
            .extract::<PyRef<'_, PyProcId>>()
            .is_ok_and(|other| self.inner == other.inner))
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<(Bound<'py, PyAny>, (String,))> {
        Ok((slf.getattr("from_string")?, (slf.borrow().__str__(),)))
    }
}

/// Wrapper around a proc that provides utilities to implement a python actor.
#[derive(Clone, Debug)]
#[pyclass(
    name = "Proc",
    module = "monarch._rust_bindings.monarch_hyperactor.proc",
    from_py_object
)]
pub struct PyProc {
    pub(super) inner: Proc,
}

#[pymethods]
impl PyProc {
    #[new]
    #[pyo3(signature = ())]
    fn new() -> PyResult<Self> {
        Ok(Self {
            inner: Proc::isolated(),
        })
    }

    #[getter]
    fn addr(&self) -> String {
        self.inner.proc_addr().addr().to_string()
    }

    #[getter]
    fn name(&self) -> String {
        self.inner
            .proc_addr()
            .label()
            .map(|l: &hyperactor::id::Label| l.as_str().to_string())
            .unwrap_or_else(|| self.inner.proc_addr().id().to_string())
    }

    #[getter]
    fn id(&self) -> String {
        self.inner.proc_addr().to_string()
    }

    fn destroy<'py>(
        &mut self,
        timeout_in_secs: u64,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyList>> {
        let mut inner = self.inner.clone();
        let (_stopped, aborted) = signal_safe_block_on(py, async move {
            inner
                .destroy_and_wait(Duration::from_secs(timeout_in_secs), "destroy")
                .await
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))
        })??;
        let aborted_actors = aborted
            .into_iter()
            .map(|actor_id| format!("{}", actor_id))
            .collect::<Vec<_>>();
        // TODO: i don't think returning this list is of much use for
        // anything?
        PyList::new(py, aborted_actors)
    }

    /// Spawn a low-level Python dispatcher actor.
    ///
    /// `actor` implements the Rust-binding `Actor` protocol, whose entry point
    /// is `async handle(...)`; it is not a user `monarch.actor.Actor` class with
    /// decorated endpoints. This route carries no Init message or user class to
    /// classify, so it always retains the async event-loop topology.
    ///
    /// User actors go through `ProcMesh.spawn`, which classifies their endpoint
    /// methods before native spawn and passes the resulting [`ActorKind`].
    #[pyo3(signature = (actor, name=None))]
    fn spawn<'py>(
        &self,
        py: Python<'py>,
        actor: &Bound<'py, PyType>,
        name: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let proc = self.inner.clone();
        let pickled_type = PickledPyObject::pickle(actor.as_any())?;
        crate::runtime::future_into_py(py, async move {
            // The low-level Actor protocol has one async `handle` entry point
            // and no user endpoint class to classify.
            let actor = PythonActor::new(pickled_type, None, None, ActorKind::Async)?;
            Ok(PythonActorHandle {
                inner: proc.spawn_with_label(name.as_deref().unwrap_or("anon"), actor),
            })
        })
    }

    /// Blocking form of [`Self::spawn`], with the same low-level async-dispatch
    /// contract.
    #[pyo3(signature = (actor, name=None))]
    fn spawn_blocking<'py>(
        &self,
        py: Python<'py>,
        actor: &Bound<'py, PyType>,
        name: Option<String>,
    ) -> PyResult<PythonActorHandle> {
        let proc = self.inner.clone();
        let pickled_type = PickledPyObject::pickle(actor.as_any())?;
        Ok(PythonActorHandle {
            inner: signal_safe_block_on(py, async move {
                // The low-level Actor protocol has one async `handle` entry
                // point and no user endpoint class to classify.
                let actor = PythonActor::new(pickled_type, None, None, ActorKind::Async)?;
                Ok(proc.spawn_with_label(name.as_deref().unwrap_or("anon"), actor))
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            .map_err(|e: anyhow::Error| PyRuntimeError::new_err(e.to_string()))?,
        })
    }
}

impl PyProc {
    pub fn new_from_proc(proc: Proc) -> Self {
        Self { inner: proc }
    }
}

#[pyclass(
    frozen,
    name = "ActorAddr",
    module = "monarch._rust_bindings.monarch_hyperactor.proc",
    from_py_object
)]
#[derive(Clone)]
pub struct PyActorAddr {
    pub(super) inner: hyperactor::ActorAddr,
}

impl From<hyperactor::ActorAddr> for PyActorAddr {
    fn from(actor_id: hyperactor::ActorAddr) -> Self {
        Self { inner: actor_id }
    }
}

impl From<PyActorAddr> for hyperactor::ActorAddr {
    fn from(val: PyActorAddr) -> Self {
        val.inner
    }
}

#[pymethods]
impl PyActorAddr {
    #[new]
    #[pyo3(signature = (*, addr, proc_name, actor_name))]
    fn new(addr: &str, proc_name: &str, actor_name: &str) -> PyResult<Self> {
        let addr: ChannelAddr = addr.parse().map_err(|e| {
            PyValueError::new_err(format!("Failed to parse channel address '{}': {}", addr, e))
        })?;
        Ok(Self {
            inner: hyperactor::ProcAddr::instance(addr, proc_name).actor_addr(actor_name),
        })
    }

    #[staticmethod]
    fn from_string(actor_id: &str) -> PyResult<Self> {
        Ok(Self {
            inner: actor_id.parse().map_err(|e| {
                PyValueError::new_err(format!(
                    "Failed to extract actor id from {}: {}",
                    actor_id, e
                ))
            })?,
        })
    }

    #[getter]
    fn addr(&self) -> String {
        self.inner.proc_addr().addr().to_string()
    }

    #[getter]
    fn proc_name(&self) -> String {
        self.inner
            .proc_addr()
            .label()
            .map(|l: &hyperactor::id::Label| l.as_str().to_string())
            .unwrap_or_else(|| self.inner.proc_addr().id().to_string())
    }

    #[getter]
    fn actor_name(&self) -> String {
        self.inner
            .label()
            .map(|l: &hyperactor::id::Label| l.as_str().to_string())
            .unwrap_or_else(|| self.inner.uid().to_string())
    }

    #[getter]
    fn label(&self) -> Option<String> {
        self.inner
            .label()
            .map(|l: &hyperactor::id::Label| l.as_str().to_string())
    }

    #[getter]
    fn proc_label(&self) -> Option<String> {
        self.inner
            .proc_addr()
            .label()
            .map(|l: &hyperactor::id::Label| l.as_str().to_string())
    }

    #[getter]
    fn uid(&self) -> String {
        self.inner.uid().to_string()
    }

    #[getter]
    fn pid(&self) -> String {
        self.uid()
    }

    #[getter]
    fn proc_id(&self) -> String {
        self.inner.proc_addr().to_string()
    }

    #[getter]
    fn is_root(&self) -> bool {
        self.inner.is_root()
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __hash__(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.inner.to_string().hash(&mut hasher);
        hasher.finish()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> PyResult<bool> {
        if let Ok(other) = other.extract::<PyActorAddr>() {
            Ok(self.inner == other.inner)
        } else {
            Ok(false)
        }
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<(Bound<'py, PyAny>, (String,))> {
        Ok((slf.getattr("from_string")?, (slf.borrow().__str__(),)))
    }
}

impl From<&PyActorAddr> for hyperactor::ActorAddr {
    fn from(actor_id: &PyActorAddr) -> Self {
        actor_id.inner.clone()
    }
}

impl std::fmt::Debug for PyActorAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InstanceStatus {
    Running,
    Stopped,
}

/// Wrapper around a [`wirevalue::Any`] that allows returning it to python and
/// passed to python based detached actors to send to other actors.
#[pyclass(
    frozen,
    name = "Serialized",
    module = "monarch._rust_bindings.monarch_hyperactor.proc"
)]
#[derive(Debug)]
pub struct PySerialized {
    inner: wirevalue::Any,
    /// The handler port for this message type.
    port: u64,
}

impl PySerialized {
    pub fn new<M: RemoteMessage>(message: &M) -> PyResult<Self> {
        Ok(Self {
            inner: wirevalue::Any::serialize(message).map_err(|err| {
                PyRuntimeError::new_err(format!(
                    "failed to serialize message of type {} to Any: {}",
                    std::any::type_name::<M>(),
                    err
                ))
            })?,
            port: M::port(),
        })
    }

    pub fn deserialized<M: RemoteMessage>(&self) -> PyResult<M> {
        self.inner.deserialized().map_err(|err| {
            PyRuntimeError::new_err(format!("failed to deserialize message: {}", err))
        })
    }

    /// The handler port for this message type.
    pub fn port(&self) -> u64 {
        self.port
    }
}

/// Wrapper around an instance of an actor that provides utilities to implement
/// a python actor. This helps by allowing users to specialize the actor to the
/// message type they want to handle.
pub struct InstanceWrapper<M: RemoteMessage> {
    instance: Client,
    message_receiver: PortReceiver<M>,
    status: InstanceStatus,
    actor_id: hyperactor::ActorAddr,
}

impl<M: RemoteMessage> InstanceWrapper<M> {
    pub fn new(proc: &PyProc, actor_name: &str) -> Result<Self> {
        let instance = proc.inner.client(actor_name);
        // TEMPORARY: remove after using fixed handler ports.
        let (_handler_port, message_receiver) = instance.bind_handler_port::<M>();

        let actor_id = instance.self_addr().clone();

        Ok(Self {
            instance,
            message_receiver,
            status: InstanceStatus::Running,
            actor_id,
        })
    }

    /// Send a message to any actor. It is the responsibility of the caller to ensure the right
    /// payload accepted by the target actor has been serialized and provided to this function.
    pub fn send(&self, actor_id: &PyActorAddr, message: &PySerialized) -> PyResult<()> {
        hyperactor::internal_macro_support::tracing::debug!(
            name = "py_send_message",
            actor_id =
                hyperactor::internal_macro_support::tracing::field::display(self.actor_addr()),
            receiver_actor_id = tracing::field::display(&actor_id.inner),
            ?message,
        );
        actor_id
            .inner
            .port_addr(hyperactor::Port::handler_id(message.port(), None))
            .send(&self.instance, message.inner.clone());
        Ok(())
    }

    /// Make sure the actor is still alive (in the `Running` state).
    fn ensure_alive(&self) -> Result<()> {
        anyhow::ensure!(
            self.status == InstanceStatus::Running,
            "actor is not running"
        );
        Ok(())
    }

    /// Get the next message from the queue. It will wait until a message is received
    /// or the timeout is reached in which case it will return None.
    #[hyperactor::instrument(level = "trace", fields(actor_id = hyperactor::internal_macro_support::tracing::field::display(self.actor_addr())))]
    pub async fn next_message(&mut self, timeout_msec: Option<u64>) -> Result<Option<M>> {
        hyperactor::declare_static_timer!(
            PY_NEXT_MESSAGE_TIMER,
            "py_next_message",
            hyperactor_telemetry::TimeUnit::Nanos
        );
        let metric_pairs = hyperactor::kv_pairs!("actor_id" => self.actor_addr().to_string(), "mode" => match timeout_msec{
            None => "blocking",
            Some(0) => "polling",
            Some(_) => "blocking_with_timeout",
        });
        let _timer = PY_NEXT_MESSAGE_TIMER.start(metric_pairs);
        self.ensure_alive()?;
        match timeout_msec {
            // Blocking wait for next message.
            None => {
                self.message_receiver.recv().await.map(Some)},
            Some(0) => {
                // Non-blocking.
                // Try to get next message without waiting.
                self.message_receiver.try_recv()
            }
            Some(timeout_msec) => {
                // Blocking wait with a timeout.
                match tokio::time::timeout(
                    Duration::from_millis(timeout_msec),
                    self.message_receiver.recv(),
                )
                .await
                {
                    Ok(output) => output.map(Some),
                    Err(_) => Ok(None), // Timeout reached
                }
            }
        }
        .map_err(|err| err.into())
        .inspect_err(|err| {
            hyperactor::metrics::ACTOR_MESSAGE_RECEIVE_ERRORS.add(1, hyperactor::kv_pairs!("actor_id" => self.actor_addr().to_string()));
            tracing::error!(err=?err, actor_id=%self.actor_addr(), "unable to receive next py message");
        })
        .inspect(|_|{
            hyperactor::metrics::ACTOR_MESSAGES_RECEIVED.add(1, hyperactor::kv_pairs!("actor_id" => self.actor_addr().to_string()));
        })
    }

    /// Put the actor in stopped mode and return any messages that were received.
    #[hyperactor::instrument(fields(actor_id=hyperactor::internal_macro_support::tracing::field::display(self.actor_addr())))]
    pub fn drain_and_stop(&mut self) -> Result<Vec<M>> {
        self.ensure_alive()?;
        let messages: Vec<M> = self.message_receiver.drain().into_iter().collect();
        tracing::info!("stopping the client actor in Python client");
        self.status = InstanceStatus::Stopped;
        Ok(messages)
    }

    pub fn instance(&self) -> &Client {
        &self.instance
    }

    pub fn actor_addr(&self) -> &hyperactor::ActorAddr {
        &self.actor_id
    }
}

pub fn register_python_bindings(hyperactor_mod: &Bound<'_, PyModule>) -> PyResult<()> {
    hyperactor_mod.add_class::<PyUid>()?;
    hyperactor_mod.add_class::<PyProcId>()?;
    hyperactor_mod.add_class::<PyProc>()?;
    hyperactor_mod.add_class::<PyActorAddr>()?;
    hyperactor_mod.add_class::<PySerialized>()?;
    Ok(())
}
