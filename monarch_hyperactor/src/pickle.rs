/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Pickling support for Monarch.
//!
//! This module pickles Python objects for actor messages, collecting tensor
//! engine references and out-of-band mesh references during serialization so
//! they are restored together on decode.
//!
//! ## Out-of-band mesh-reference invariants
//!
//! Mesh references (proc/host/actor meshes) are not pickled inline. They ride
//! *out of band* in a `refs` table carried next to the payload bytes, leaving a
//! `pop_mesh_reference` sentinel in the pickle stream. Two invariants keep the
//! table and its payload from ever drifting apart:
//!
//! **REFS-1 (ref-aware decode).** Any payload that can carry out-of-band refs
//! must be decoded only through a ref-aware path: `PicklingState::from_parts`
//! and `PicklingState::unpickle`, as wrapped by `PythonMessage::decode` and
//! `PythonResponseMessage::decode`. A bare `pickle.loads`/`cloudpickle.loads`
//! on the payload bytes drops the table, so a sentinel later pops with no active
//! state and raises "No active pickling state". The raw payload bytes are
//! deliberately not exposed on `PythonMessage` (there is no `.message` getter),
//! so a bare decode is not even expressible from Python.
//!
//! **REFS-2 (refs preserved through intermediates).** Any intermediate that
//! relays a payload -- `PythonResponseMessage` and the `ValueOverlay` behind a
//! `.call()` valuemesh -- must carry its `refs` beside the bytes, all the way to
//! the decode site. Dropping refs at a relay boundary reintroduces the REFS-1
//! failure downstream. Refs are therefore part of `PythonResponseMessage`
//! equality: two runs with identical bytes but different refs must not coalesce.
//!
//! These invariants have one sound exception. A table entry and a
//! `pop_mesh_reference` sentinel are emitted together during pickling (1:1),
//! so an empty `refs` table means the payload carries no sentinels: a bare
//! decode of it pops nothing and is sound. `ValueMesh` construction
//! (`build_reply_mesh` in `endpoint.rs`) uses this to preserve lazy element
//! unpickling: a ref-empty batch uses `PyValueMesh::build_from_parts`, whose
//! cells resolve on access outside the ref-aware path, in the calling actor's
//! context (REPLY-1). A ref-carrying batch
//! instead reunites every run's refs before `build_from_objects`. Successful
//! Python batches are built at observation; exception batches on the collector.
//! This lazy cell access is the sole bare decode of a payload that could carry
//! refs; the batch-wide check in `build_reply_mesh()` is its gate.
//!
//! ## Reply decode-context invariants
//!
//! Alice calls an endpoint on Bob. Bob's reply contains a `Port` addressed
//! to Bob's inbox. The reply is for Alice, so a message later sent through
//! that `Port` must come from Alice. Unpickling the reply rebuilds the
//! `Port`, and the rebuilt `Port` takes its sender from `context()`. So
//! wherever and whenever Bob's reply is unpickled, `context()` must be
//! Alice's.
//!
//! The reply is not always unpickled on Alice's thread. It may be decoded on
//! a Tokio worker, read on a plain thread, or read from a lazy `ValueMesh`
//! cell by another actor in the same process, Carol. Suppose it were
//! unpickled in whatever context the decoding thread has. On a Tokio worker
//! there is no actor at all, and a worker process refuses to start a client
//! there, so the reply would fail. In Carol's context the failure would be
//! quieter. A message Carol sends through the `Port` would still reach Bob,
//! but from Carol, and nothing would fail. Everything that depends on the
//! sender would be wrong: if the message couldn't be delivered, it would
//! bounce to Carol, not Alice. The sender would also depend on luck. If
//! another rank's reply had carried a mesh reference, the whole batch would
//! have been decoded eagerly, when Alice's `get()` built the `ValueMesh`, and
//! the `Port` would send as Alice.
//!
//! These invariants cover the replies a call hands back to its caller: a
//! Future's result, a `ValueMesh`'s cells, and a stream's items.
//!
//! **REPLY-1 (caller's context).** Every endpoint reply, value or remote
//! exception, is unpickled with Monarch's actor context set to the context
//! of the actor that made the call. This holds on whichever thread decodes
//! it, and whether it is decoded on arrival or read later from a lazy
//! `ValueMesh` cell. So a `Port` rebuilt from a reply is bound to the
//! calling actor: a message sent through it comes from that actor, whoever
//! reads the reply, whenever, and whoever sends through it. Sending a
//! `Port` in a message gives the receiver its own `Port`, rebuilt for the
//! receiver (`Port.__reduce__`); the original still sends as before. Handing
//! the same `Port` object to another actor without a message keeps its
//! sender.
//!
//! **REPLY-2 (scoped install).** The caller's context is installed only for
//! one synchronous unpickle. Afterwards the decoding thread's previous
//! context is back, whether it was set or unset, on success, error or
//! unwind. It is never held across an `await`.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use futures::StreamExt;
use futures::stream;
use hyperactor::Instance;
use monarch_types::py_global;
#[cfg(test)]
use ndslice::Extent;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::PyList;
use serde_multipart::Part;

use crate::actor::MeshRef;
use crate::actor::PyMeshRef;
use crate::actor::PythonActor;
use crate::actor::PythonMessage;
use crate::actor::PythonMessageKind;
use crate::actor_mesh::ActorMeshFut;
use crate::buffers::Buffer;
#[cfg(test)]
use crate::context::PyContext;
use crate::context::PyInstance;
use crate::handle::PyHandle;
use crate::runtime::GilSite;
use crate::runtime::monarch_with_gil;

// cloudpickle module for serialization
py_global!(cloudpickle, "cloudpickle", "cloudpickle");

py_global!(_unpickle, "pickle", "loads");

// Importing monarch._src.actor.pickle applies a monkeypatch to cloudpickle
// that injects RemoteImportLoader into pickled function globals, enabling
// source loading for pickle-by-value code on remote hosts (needed for
// debugger and tracebacks). We access this before pickling to ensure
// the monkeypatch is applied.
py_global!(
    pickle_monkeypatch,
    "monarch._src.actor.pickle",
    "_function_getstate"
);

// Check if torch has been loaded into the current Python process.
// Returns the torch module if loaded, otherwise None.
py_global!(maybe_torch_fn, "monarch._src.actor.pickle", "maybe_torch");

py_global!(dump_fn, "monarch._src.actor.pickle", "dump");

// Torch-aware dump function: uses a Pickler subclass with dispatch_table
// entries for torch storage types (UntypedStorage, TypedStorage, etc.).
py_global!(torch_dump_fn, "monarch._src.actor.pickle", "torch_dump");

// Torch-aware loads function: wraps cloudpickle.loads with
// torch.utils._python_dispatch._disable_current_modes().
py_global!(torch_loads_fn, "monarch._src.actor.pickle", "torch_loads");

// Thread-local storage for the active pickling state.
// Set by pickle/unpickle operations so free functions used in __reduce__
// implementations can access it.
//
// It is thread-local by design: two threads pickling at once (even the same
// mesh ref) collect into independent `mesh_references` / `pending_mesh_fills`,
// so there is nothing shared to race on. `pickle()` then moves the state out of
// the thread-local into an owned `PicklingState` before the GIL-releasing
// `PicklingState::resolve`, so the sender-side slot fill mutates a single-owner
// value across its awaits, never this thread-local. Both properties (thread-
// local, and moved out before resolve) are what make releasing the GIL safe.
thread_local! {
    static ACTIVE_PICKLING_STATE: RefCell<Option<ActivePicklingState>> = const { RefCell::new(None) };
}

/// Counters for tests. `PENDING_RESERVE_COUNT` bumps when a still-pending mesh
/// reserves an out-of-band slot on the send side; it is pending-specific (a
/// resolved mesh fills directly), so it proves the pending path ran.
/// `MESH_POP_COUNT` bumps when any out-of-band mesh reference is reunited on the
/// decode side; it is not pending-specific, since a resolved mesh also travels
/// out-of-band, so it proves receive and reconstruct, not pending-ness.
static PENDING_RESERVE_COUNT: AtomicUsize = AtomicUsize::new(0);
static MESH_POP_COUNT: AtomicUsize = AtomicUsize::new(0);

/// RAII guard that sets the thread-local `ACTIVE_PICKLING_STATE` on creation
/// and restores the previous state (if any) on drop. This supports nesting:
/// if a guard already exists, the new guard saves the old state and restores
/// it when dropped, even on panic.
struct ActivePicklingGuard {
    previous: Option<ActivePicklingState>,
}

impl ActivePicklingGuard {
    /// Set `state` as the active pickling state, saving any existing state.
    fn enter(state: ActivePicklingState) -> Self {
        let previous = ACTIVE_PICKLING_STATE.with(|cell| cell.borrow_mut().replace(state));
        Self { previous }
    }
}

impl Drop for ActivePicklingGuard {
    fn drop(&mut self) {
        ACTIVE_PICKLING_STATE.with(|cell| {
            *cell.borrow_mut() = self.previous.take();
        });
    }
}

// The Monarch context of the actor that made a call, and the context variable
// that holds it while one of its replies is unpickled.
py_global!(context, "monarch._src.actor.actor_mesh", "context");
py_global!(context_var, "monarch._src.actor.actor_mesh", "_context");

/// The context of the actor that made a call. Its replies unpickle in this
/// context on whichever thread decodes them, so unpickle hooks, including
/// `Port` reconstruction, see that actor (REPLY-1).
///
/// The payload is any Python object, not only the Rust `Context` class,
/// because tests install stand-in contexts.
pub(crate) struct CallerContext(Py<PyAny>);

impl CallerContext {
    /// Record the current `context()`, on the caller's thread.
    ///
    /// A reply can be decoded on a thread that cannot tell who the caller is,
    /// such as a Tokio worker, so the call records its actor here and each
    /// decode installs that recording.
    pub(crate) fn capture(py: Python<'_>) -> PyResult<Self> {
        Ok(Self(context(py).call0()?.unbind()))
    }

    /// The recorded context's actor instance, for native work when sending.
    pub(crate) fn instance(&self, py: Python<'_>) -> PyResult<Instance<PythonActor>> {
        let instance: PyRef<PyInstance> = self.0.bind(py).getattr("actor_instance")?.extract()?;
        Ok(instance.clone().into_instance())
    }

    pub(crate) fn clone_ref(&self, py: Python<'_>) -> Self {
        Self(self.0.clone_ref(py))
    }

    /// Run `decode` with `actor_mesh._context` set to this context (REPLY-1).
    /// A drop guard restores the previous state with `ContextVar.reset(token)`,
    /// on success, error or unwind (REPLY-2).
    ///
    /// The caller holds the GIL throughout. The context is reset before this
    /// returns, so it is never installed across an `await`.
    pub(crate) fn decode<T>(
        &self,
        py: Python<'_>,
        decode: impl FnOnce(Python<'_>) -> PyResult<T>,
    ) -> PyResult<T> {
        let token = context_var(py).call_method1("set", (self.0.bind(py),))?;
        let _installed = InstalledContext { token };
        decode(py)
    }

    /// A context built from `instance`, as `Context._from_instance` builds
    /// one, for tests that have an instance but no Monarch context. It also
    /// makes sure the context variable a decode installs this into exists.
    #[cfg(test)]
    pub(crate) fn for_instance(py: Python<'_>, instance: Instance<PythonActor>) -> PyResult<Self> {
        ensure_test_context_module(py)?;
        let instance = Py::new(py, PyInstance::from(instance))?;
        let point = Extent::unity()
            .point_of_rank(0)
            .expect("rank 0 should exist in the unit extent");
        let context = PyContext::from_parts(instance, point, None, None);
        Ok(Self(Py::new(py, context)?.into_any()))
    }
}

/// The Rust-only test target does not package Monarch's Python modules.
/// Supply `actor_mesh.context` and `actor_mesh._context` when they are missing,
/// leaving any existing module and its attributes intact.
#[cfg(test)]
fn ensure_test_context_module(py: Python<'_>) -> PyResult<()> {
    py.run(
        cr#"
import sys, types
from contextvars import ContextVar

parent = None
parts = "monarch._src.actor.actor_mesh".split(".")
for i, part in enumerate(parts):
    name = ".".join(parts[: i + 1])
    module = sys.modules.get(name)
    if module is None:
        module = types.ModuleType(name)
        sys.modules[name] = module
    if parent is not None and not hasattr(parent, part):
        setattr(parent, part, module)
    parent = module
if not hasattr(parent, "context"):
    parent._context = ContextVar("test_context", default=None)
    parent.context = parent._context.get
"#,
        None,
        None,
    )
}

/// Restores `actor_mesh._context` to its state before
/// [`CallerContext::decode`] set it (REPLY-2). `reset(token)` puts back the
/// exact prior state, including "unset".
struct InstalledContext<'py> {
    token: Bound<'py, PyAny>,
}

impl Drop for InstalledContext<'_> {
    fn drop(&mut self) {
        let py = self.token.py();
        // A drop guard cannot return an error, so report it instead.
        if let Err(err) = context_var(py).call_method1("reset", (&self.token,)) {
            err.write_unraisable(py, None);
        }
    }
}

/// State maintained during active pickling/unpickling operations.
///
/// This is the thread-local state used while cloudpickle is running.
/// It collects tensor engine references and pending pickles during serialization.
struct ActivePicklingState {
    /// References to tensor engine objects that need special handling.
    tensor_engine_references: VecDeque<Py<PyAny>>,
    /// Mesh references collected out-of-band into the message's `refs` table.
    /// A `None` is a slot reserved for a pending mesh, filled sender-side.
    mesh_references: VecDeque<Option<MeshRef>>,
    /// Reserved slots and the pending creations that will supply their refs.
    pending_mesh_fills: Vec<(usize, PendingMeshFill)>,
    /// Whether tensor engine references are allowed in this pickling context.
    allow_tensor_engine_references: bool,
    /// Whether mesh references are collected out-of-band in this context.
    allow_mesh_references: bool,
}

/// A pending mesh creation needed before a message can be sent.
///
/// Pickling reserves a slot in the message's reference table because the
/// mesh's reference is not available yet. `PicklingState::resolve` waits
/// for creation and fills that slot without rewriting the pickled bytes.
///
/// Actor meshes supply their existing Rust creation future, polled directly
/// by `resolve` without spawning a waiter. Host and proc meshes supply Handles
/// over their already-running native creation.
pub(crate) enum PendingMeshFill {
    /// A host or proc mesh whose stored Handle supplies its resolved wrapper.
    Handle(PyHandle),
    /// An actor mesh's creation future, polled by the sender's slot resolution.
    Actor(ActorMeshFut),
}

impl PendingMeshFill {
    /// Wait for creation and extract the reference to put in the reserved slot.
    async fn resolve(self) -> PyResult<MeshRef> {
        match self {
            Self::Actor(mesh) => mesh
                .await?
                .mesh_ref()
                .map(|mesh| MeshRef::Actor(Box::new(mesh))),
            Self::Handle(handle) => {
                let observer = handle.wait_future();
                let value = observer.await?;
                drop(handle);
                monarch_with_gil(GilSite::Convert, |py| {
                    crate::actor::mesh_ref_from_pyobject(value.bind(py))
                })
                .await
            }
        }
    }
}

impl ActivePicklingState {
    /// Create a new ActivePicklingState.
    fn new(allow_tensor_engine_references: bool, allow_mesh_references: bool) -> Self {
        Self {
            tensor_engine_references: VecDeque::new(),
            mesh_references: VecDeque::new(),
            pending_mesh_fills: Vec::new(),
            allow_tensor_engine_references,
            allow_mesh_references,
        }
    }

    /// Convert this active state into a frozen PicklingState.
    fn into_pickling_state(self, buffer: Part) -> PicklingStateInner {
        PicklingStateInner {
            buffer,
            tensor_engine_references: self.tensor_engine_references,
            mesh_references: self.mesh_references,
            pending_mesh_fills: self.pending_mesh_fills,
        }
    }
}

/// Inner data for a completed pickling operation.
///
/// This contains the pickled bytes as a fragmented [`Part`] (zero-copy)
/// and any collected references.
pub struct PicklingStateInner {
    /// The pickled bytes as a fragmented Part (zero-copy).
    buffer: Part,
    /// References to tensor engine objects that need special handling.
    tensor_engine_references: VecDeque<Py<PyAny>>,
    /// Mesh references carried out-of-band into the message's `refs` table.
    /// A `None` is a slot reserved for a pending mesh, filled sender-side.
    mesh_references: VecDeque<Option<MeshRef>>,
    /// Pending mesh slots awaiting a sender-side fill.
    pending_mesh_fills: Vec<(usize, PendingMeshFill)>,
}

impl PicklingStateInner {
    /// Take the Part (pickled bytes) from this inner state.
    pub fn take_buffer(self) -> Part {
        self.buffer
    }

    /// The size in bytes of the pickled payload.
    pub fn payload_len(&self) -> usize {
        self.buffer.len()
    }
}

/// Python-visible wrapper for the result of a pickling operation.
///
/// Contains the pickled bytes and any tensor engine references or pending
/// pickles that were collected during serialization.
#[pyclass(module = "monarch._rust_bindings.monarch_hyperactor.pickle")]
pub struct PicklingState {
    inner: Option<PicklingStateInner>,
}

// Slot resolution moves the state between threads; its actor future must keep
// the Python wrapper Send + Sync even though only one resolver owns each state.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<PicklingState>();
};

impl PicklingState {
    /// Collect the slots a real reducer reserves, without invoking cloudpickle.
    /// Used by native tests that control the lifetime of slot resolution itself.
    #[cfg(test)]
    pub(crate) fn collect_mesh_references_for_test<T>(collect: impl FnOnce() -> T) -> (Self, T) {
        let _guard = ActivePicklingGuard::enter(ActivePicklingState::new(false, true));
        let result = collect();
        let active = ACTIVE_PICKLING_STATE
            .with(|cell| cell.borrow_mut().take())
            .expect("the guard installed an active pickling state");
        let inner = active.into_pickling_state(Part::from(Vec::<u8>::new()));
        (Self { inner: Some(inner) }, result)
    }

    pub fn take_inner(&mut self) -> PyResult<PicklingStateInner> {
        self.inner.take().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("PicklingState has already been consumed")
        })
    }

    fn inner_ref(&self) -> PyResult<&PicklingStateInner> {
        self.inner.as_ref().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("PicklingState has already been consumed")
        })
    }

    fn has_pending_mesh_fills(&self) -> PyResult<bool> {
        Ok(!self.inner_ref()?.pending_mesh_fills.is_empty())
    }

    /// Build a PicklingState directly from already-separated parts: the pickled
    /// `buffer`, the ordered local-state/tensor-engine list, and the resolved
    /// mesh-reference table. Used by `PythonMessage::decode` so a message's
    /// payload is always unpickled together with its `refs`.
    pub(crate) fn from_parts(
        buffer: Part,
        tensor_engine_references: VecDeque<Py<PyAny>>,
        mesh_references: VecDeque<Option<MeshRef>>,
    ) -> Self {
        Self {
            inner: Some(PicklingStateInner {
                buffer,
                tensor_engine_references,
                mesh_references,
                pending_mesh_fills: Vec::new(),
            }),
        }
    }
}

#[pymethods]
impl PicklingState {
    /// Create a new PicklingState from a buffer and optional tensor engine references.
    ///
    /// This is used for unpickling received messages that may contain tensor engine
    /// references that need to be restored during deserialization.
    #[new]
    #[pyo3(signature = (buffer, tensor_engine_references=None, mesh_references=None))]
    fn py_new(
        py: Python<'_>,
        buffer: PyRef<'_, crate::buffers::FrozenBuffer>,
        tensor_engine_references: Option<&Bound<'_, PyList>>,
        mesh_references: Option<Vec<Py<PyMeshRef>>>,
    ) -> PyResult<Self> {
        let refs: VecDeque<Py<PyAny>> = tensor_engine_references
            .map(|list| list.iter().map(|item| item.unbind()).collect())
            .unwrap_or_default();

        // pyo3 type-checks each element as a `PyMeshRef` during extraction.
        let mesh_refs: VecDeque<Option<MeshRef>> = mesh_references
            .map(|list| {
                list.into_iter()
                    .map(|m| Some(m.borrow(py).inner.clone()))
                    .collect()
            })
            .unwrap_or_default();

        Ok(Self {
            inner: Some(PicklingStateInner {
                buffer: Part::from(buffer.inner.clone()),
                tensor_engine_references: refs,
                mesh_references: mesh_refs,
                pending_mesh_fills: Vec::new(),
            }),
        })
    }

    /// Get a copy of all tensor engine references from this pickling state.
    ///
    /// Returns a Python list containing copies of the tensor engine references.
    fn tensor_engine_references(&self, py: Python<'_>) -> PyResult<Py<PyList>> {
        let inner = self.inner_ref()?;
        let refs: Vec<Py<PyAny>> = inner
            .tensor_engine_references
            .iter()
            .map(|r| r.clone_ref(py))
            .collect();
        Ok(PyList::new(py, refs)?.unbind())
    }

    /// Get the buffer from this pickling state.
    ///
    /// Returns a FrozenBuffer containing the pickled bytes.
    /// This does not consume the PicklingState.
    fn buffer(&self) -> PyResult<crate::buffers::FrozenBuffer> {
        let inner = self.inner_ref()?;
        Ok(crate::buffers::FrozenBuffer {
            inner: inner.buffer.clone().into_bytes(),
        })
    }

    /// Unpickle the buffer contents.
    ///
    /// This consumes the PicklingState. It will fail if there are any pending
    /// pickles that haven't been resolved.
    pub(crate) fn unpickle(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let inner = self.take_inner()?;

        // Set up an active state for unpickling (to handle pop calls).
        // The guard restores any previous state on drop (including on panic).
        let mut active = ActivePicklingState::new(false, false);
        active.tensor_engine_references = inner.tensor_engine_references;
        active.mesh_references = inner.mesh_references;
        active.pending_mesh_fills = inner.pending_mesh_fills;

        let _guard = ActivePicklingGuard::enter(active);

        let frozen = crate::buffers::FrozenBuffer {
            inner: inner.buffer.into_bytes(),
        };

        // Unpickle the object. If torch is loaded, use torch_loads which
        // disables dispatch modes during unpickling.
        let result = if maybe_torch_fn(py).call0()?.is_truthy()? {
            torch_loads_fn(py).call1((frozen,))
        } else {
            cloudpickle(py).getattr("loads")?.call1((frozen,))
        };

        result.map(|obj| obj.unbind())
    }
}

/// Unpickle an endpoint reply for the actor that made the call.
///
/// Reunite the pickle bytes with their mesh-reference table, and unpickle them
/// in `caller`'s context (REPLY-1). The previous context is restored on success
/// or error (REPLY-2). The caller must hold the GIL;
/// this function does not acquire it or schedule work.
///
/// A reply may contain a `Port`. Rebuilding it must use the calling actor's
/// instance, because later sends through that Port come from this actor.
/// Decoding can run on a Tokio worker rather than the actor's Python thread,
/// and looking up `context()` there could create a new client instead.
///
/// The supplied bytes and references are consumed. A caller retaining the
/// original reply must pass a cloned `Part` and cloned references. Accepting
/// an iterator lets that caller clone references directly into the table,
/// without allocating an intermediate vector.
///
/// Return the Python value or exception object, or a local unpickling error.
/// The caller interprets an exception object according to the reply's kind;
/// this function does not turn that object into a returned `PyErr`.
pub(crate) fn unpickle_reply(
    py: Python<'_>,
    message: Part,
    refs: impl IntoIterator<Item = MeshRef>,
    caller: &CallerContext,
) -> PyResult<Py<PyAny>> {
    let mesh_references = refs.into_iter().map(Some).collect();
    let mut state = PicklingState::from_parts(message, VecDeque::new(), mesh_references);
    // REPLY-1: the reply unpickles in the calling actor's context.
    caller.decode(py, |py| state.unpickle(py))
}

impl PicklingState {
    /// Fill the reserved mesh slots from their pending creations, producing a
    /// PicklingState whose out-of-band `refs` table is fully populated.
    ///
    /// Waits for creations concurrently and writes each reference into the slot
    /// it reserved. The payload bytes are unchanged (no re-pickle).
    pub async fn resolve(mut self) -> PyResult<PicklingState> {
        let inner = self.inner.as_mut().ok_or_else(|| {
            pyo3::exceptions::PyRuntimeError::new_err("PicklingState has already been consumed")
        })?;
        // Move the fills out without cloning Python objects or taking the GIL.
        let fills = std::mem::take(&mut inner.pending_mesh_fills);
        let concurrency = fills.len().max(1);
        let mut resolved = stream::iter(fills)
            .map(|(index, fill)| async move { fill.resolve().await.map(|mesh| (index, mesh)) })
            .buffer_unordered(concurrency);
        while let Some(result) = resolved.next().await {
            let (index, mesh_ref) = result?;
            inner.mesh_references[index] = Some(mesh_ref);
        }

        Ok(self)
    }
}

/// A message whose reserved mesh slots must be filled before it can be sent.
///
/// Contains a `PythonMessageKind` and a `PicklingState`. The `PicklingState` may
/// hold mesh slots reserved for pending meshes, filled sender-side once their
/// handles resolve, before the message can be converted into a `PythonMessage`.
#[pyclass(module = "monarch._rust_bindings.monarch_hyperactor.pickle")]
pub struct PendingMessage {
    pub(crate) kind: PythonMessageKind,
    state: PicklingState,
}

impl PendingMessage {
    /// Create a new PendingMessage from a kind and pickling state.
    pub fn new(kind: PythonMessageKind, state: PicklingState) -> Self {
        Self { kind, state }
    }

    /// Take ownership of the inner state from a mutable reference.
    ///
    /// This is used by pyo3 pymethods that receive `&mut PendingMessage`
    /// but need to pass ownership to the trait method.
    pub fn take(&mut self) -> PyResult<PendingMessage> {
        let inner = self.state.take_inner()?;
        Ok(PendingMessage {
            kind: std::mem::take(&mut self.kind),
            state: PicklingState { inner: Some(inner) },
        })
    }

    /// The size in bytes of the pickled payload. Out-of-band mesh references
    /// are carried beside these bytes, so they do not count towards it.
    pub(crate) fn payload_len(&self) -> usize {
        self.state
            .inner_ref()
            .expect("should be called before the message is resolved")
            .payload_len()
    }

    fn into_python_message(mut self) -> PyResult<PythonMessage> {
        let inner = self.state.take_inner()?;
        let refs: Vec<MeshRef> = inner
            .mesh_references
            .into_iter()
            .map(|reference| {
                reference.ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "mesh reference slot was never filled",
                    )
                })
            })
            .collect::<PyResult<_>>()?;
        Ok(PythonMessage::new_from_buf_with_refs(
            self.kind,
            inner.buffer,
            refs,
        ))
    }

    /// Convert this message synchronously when no mesh fills are pending.
    ///
    /// A pending message is returned unchanged in the inner `Err` so the
    /// caller can use the existing asynchronous resolution path.
    /// Every reserved `None` mesh slot is created together with one pending
    /// fill entry, while resolved and reconstructed slots are always `Some`.
    /// Therefore a fresh zero-fill message cannot fail assembly due to an
    /// unfilled slot.
    pub fn try_resolve_now(self) -> PyResult<Result<PythonMessage, PendingMessage>> {
        if self.state.has_pending_mesh_fills()? {
            return Ok(Err(self));
        }

        Ok(Ok(self.into_python_message()?))
    }

    /// Resolve any reserved mesh slots and convert this into a PythonMessage.
    ///
    /// This is an async method that:
    /// 1. Fills the reserved mesh slots from their pending handles
    /// 2. Builds a PythonMessage with the resolved bytes and `refs` table
    pub async fn resolve(self) -> PyResult<PythonMessage> {
        let Self { kind, state } = self;
        let state = state.resolve().await?;
        Self::new(kind, state).into_python_message()
    }
}

#[pymethods]
impl PendingMessage {
    /// Create a new PendingMessage from a kind and pickling state.
    #[new]
    pub fn py_new(
        kind: PythonMessageKind,
        mut state: PyRefMut<'_, PicklingState>,
    ) -> PyResult<Self> {
        // Take the inner state from the PicklingState
        let inner = state.take_inner()?;
        Ok(Self {
            kind,
            state: PicklingState { inner: Some(inner) },
        })
    }

    /// Get the message kind.
    #[getter]
    fn kind(&self) -> PythonMessageKind {
        self.kind.clone()
    }

    /// Return a materialized message when no mesh fills are pending.
    ///
    /// A `None` result leaves this object unchanged for `resolve()`.
    #[pyo3(name = "try_resolve_now")]
    fn py_try_resolve_now(&mut self) -> PyResult<Option<PythonMessage>> {
        if self.state.has_pending_mesh_fills()? {
            return Ok(None);
        }

        self.take()?.into_python_message().map(Some)
    }

    /// Fill reserved mesh slots and return a fully materialized PythonMessage.
    #[pyo3(name = "resolve")]
    fn py_resolve(&mut self) -> PyResult<PyHandle> {
        let message = self.take()?;
        Ok(PyHandle::spawn(async move { message.resolve().await }))
    }
}

/// Push a tensor engine reference to the active pickling state if one is active.
///
/// This is called from Python during pickling when a tensor engine object
/// is encountered that needs special handling.
///
/// Returns False if there is no active pickling state.
/// Returns True if the reference was successfully pushed.
/// Raises an error if tensor engine references are not allowed in the current pickling context.
#[pyfunction]
fn push_tensor_engine_reference_if_active(obj: Py<PyAny>) -> PyResult<bool> {
    ACTIVE_PICKLING_STATE.with(|cell| {
        let mut state = cell.borrow_mut();
        match state.as_mut() {
            Some(s) => {
                if !s.allow_tensor_engine_references {
                    return Err(pyo3::exceptions::PyRuntimeError::new_err(
                        "Tensor engine references are not allowed in the current pickling context",
                    ));
                }
                s.tensor_engine_references.push_back(obj);
                Ok(true)
            }
            None => Ok(false),
        }
    })
}

/// Pop a tensor engine reference from the active pickling state.
///
/// This is called from Python during unpickling to retrieve tensor engine
/// objects in the order they were pushed.
#[pyfunction]
fn pop_tensor_engine_reference(py: Python<'_>) -> PyResult<Py<PyAny>> {
    ACTIVE_PICKLING_STATE
        .with(|cell| {
            let mut state = cell.borrow_mut();
            match state.as_mut() {
                Some(s) => s.tensor_engine_references.pop_front().ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "No tensor engine references remaining",
                    )
                }),
                None => Err(pyo3::exceptions::PyRuntimeError::new_err(
                    "No active pickling state",
                )),
            }
        })
        .map(|obj| obj.clone_ref(py))
}

/// Pop a mesh reference from the active pickling state and rebuild its
/// Python mesh wrapper.
///
/// Called from the unpickle stream wherever a mesh slot was emitted in
/// place of inline bytes.
#[pyfunction]
fn pop_mesh_reference(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let mesh_ref = ACTIVE_PICKLING_STATE.with(|cell| {
        let mut state = cell.borrow_mut();
        match state.as_mut() {
            Some(s) => s.mesh_references.pop_front().ok_or_else(|| {
                pyo3::exceptions::PyRuntimeError::new_err("No mesh references remaining")
            }),
            None => Err(pyo3::exceptions::PyRuntimeError::new_err(
                "No active pickling state",
            )),
        }
    })?;
    let mesh_ref = mesh_ref.ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err("mesh reference slot was never filled")
    })?;
    MESH_POP_COUNT.fetch_add(1, Ordering::Relaxed);
    mesh_ref.reconstruct(py)
}

/// Push a mesh reference to the active pickling state if mesh-reference
/// collection is active in this context.
///
/// Returns true if the reference was collected (the caller emits a slot);
/// false otherwise (the caller inlines the reference as usual).
pub fn push_mesh_reference_if_active(mesh_ref: MeshRef) -> bool {
    ACTIVE_PICKLING_STATE.with(|cell| {
        let mut state = cell.borrow_mut();
        match state.as_mut() {
            Some(s) if s.allow_mesh_references => {
                s.mesh_references.push_back(Some(mesh_ref));
                true
            }
            _ => false,
        }
    })
}

/// Reserve a slot for a *pending* mesh whose `*MeshRef` is not available yet,
/// registering its creation for a sender-side fill once the mesh resolves.
///
/// Returns true if a slot was reserved (the caller emits a `pop_mesh_reference`
/// placeholder); false otherwise (the caller keeps its current behavior).
pub(crate) fn reserve_mesh_reference_if_active(fill: PendingMeshFill) -> bool {
    ACTIVE_PICKLING_STATE.with(|cell| {
        let mut state = cell.borrow_mut();
        match state.as_mut() {
            Some(s) if s.allow_mesh_references => {
                let index = s.mesh_references.len();
                s.mesh_references.push_back(None);
                s.pending_mesh_fills.push((index, fill));
                PENDING_RESERVE_COUNT.fetch_add(1, Ordering::Relaxed);
                true
            }
            _ => false,
        }
    })
}

/// Python-callable wrapper over [`reserve_mesh_reference_if_active`] for the
/// typed Proc/Host reduces, which reserve their pending slot from Python.
#[pyfunction]
fn reserve_mesh_reference(handle: &PyHandle) -> bool {
    reserve_mesh_reference_if_active(PendingMeshFill::Handle(handle.clone_ref()))
}

/// Pickle a Python object into a [`Buffer`].
///
/// This is the shared pickling core. The caller is responsible for setting up
/// the [`ActivePicklingGuard`] before calling this function.
fn pickle_into_buffer(py: Python<'_>, obj: &Py<PyAny>, buffer: &Py<Buffer>) -> PyResult<()> {
    // Ensure the cloudpickle monkeypatch for RemoteImportLoader is applied.
    pickle_monkeypatch(py);

    // If torch is loaded, use the torch-aware pickler that handles
    // torch storage types via dispatch_table.
    if maybe_torch_fn(py).call0()?.is_truthy()? {
        torch_dump_fn(py).call1((obj, buffer.bind(py)))?;
    } else {
        dump_fn(py).call1((obj, buffer.bind(py)))?;
    }

    Ok(())
}

/// Pickle a Python object and return the serialized data as a [`Part`].
///
/// This is a simplified variant of [`pickle`] that disallows pending pickles
/// and tensor engine references, and returns the raw serialized bytes instead
/// of a [`PicklingState`].
pub fn pickle_to_part(py: Python<'_>, obj: &Py<PyAny>) -> PyResult<Part> {
    let active = ActivePicklingState::new(false, false);
    let buffer = Py::new(py, Buffer::default())?;
    let _guard = ActivePicklingGuard::enter(active);

    pickle_into_buffer(py, obj, &buffer)?;

    Ok(buffer.borrow_mut(py).take_part())
}

/// Pickle an object with support for pending pickles and tensor engine references.
///
/// This function creates a PicklingState and calls cloudpickle.dumps with
/// an active thread-local PicklingState, allowing __reduce__ implementations
/// to push tensor engine references and pending pickles.
///
/// # Arguments
/// * `obj` - The Python object to pickle
/// * `allow_tensor_engine_references` - If true, allow tensor engine references to be registered
///
/// # Returns
/// A PicklingState containing the pickled buffer and any registered references/pending pickles
#[pyfunction]
#[pyo3(signature = (obj, allow_tensor_engine_references=true, allow_mesh_references=false))]
pub fn pickle(
    py: Python<'_>,
    obj: Py<PyAny>,
    allow_tensor_engine_references: bool,
    allow_mesh_references: bool,
) -> PyResult<PicklingState> {
    let active = ActivePicklingState::new(allow_tensor_engine_references, allow_mesh_references);
    let buffer = Py::new(py, Buffer::default())?;
    let _guard = ActivePicklingGuard::enter(active);

    pickle_into_buffer(py, &obj, &buffer)?;

    // Take the state (which may have been modified during pickling).
    // The guard will restore the previous state on drop.
    let active = ACTIVE_PICKLING_STATE
        .with(|cell| cell.borrow_mut().take())
        .expect("active pickling state should still be set");

    // Take the Part (zero-copy fragmented buffer) directly.
    let part = buffer.borrow_mut(py).take_part();
    let inner = active.into_pickling_state(part);
    Ok(PicklingState { inner: Some(inner) })
}

pub(crate) fn unpickle(
    py: Python<'_>,
    buffer: crate::buffers::FrozenBuffer,
) -> PyResult<Bound<'_, PyAny>> {
    _unpickle(py).call1((buffer.into_py_any(py)?,))
}

/// Test helper: read the pending-mesh reserve counter.
#[pyfunction]
fn _get_pending_reserve_count() -> usize {
    PENDING_RESERVE_COUNT.load(Ordering::Relaxed)
}

/// Test helper: reset the pending-mesh reserve counter to zero.
#[pyfunction]
fn _reset_pending_reserve_count() {
    PENDING_RESERVE_COUNT.store(0, Ordering::Relaxed);
}

/// Test helper: read the mesh-pop counter.
#[pyfunction]
fn _get_mesh_pop_count() -> usize {
    MESH_POP_COUNT.load(Ordering::Relaxed)
}

/// Test helper: reset the mesh-pop counter to zero.
#[pyfunction]
fn _reset_mesh_pop_count() {
    MESH_POP_COUNT.store(0, Ordering::Relaxed);
}

/// Register the pickle Python bindings into the given module.
pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PicklingState>()?;
    module.add_class::<PendingMessage>()?;
    module.add_function(wrap_pyfunction!(pickle, module)?)?;
    module.add_function(wrap_pyfunction!(
        push_tensor_engine_reference_if_active,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(pop_tensor_engine_reference, module)?)?;
    module.add_function(wrap_pyfunction!(pop_mesh_reference, module)?)?;
    module.add_function(wrap_pyfunction!(reserve_mesh_reference, module)?)?;
    module.add_function(wrap_pyfunction!(_get_pending_reserve_count, module)?)?;
    module.add_function(wrap_pyfunction!(_reset_pending_reserve_count, module)?)?;
    module.add_function(wrap_pyfunction!(_get_mesh_pop_count, module)?)?;
    module.add_function(wrap_pyfunction!(_reset_mesh_pop_count, module)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use hyperactor::ActorRef;
    use hyperactor::ProcAddr;
    use hyperactor::ProcId;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::id::Label;
    use hyperactor::id::Uid;
    use hyperactor_mesh::host_mesh::HostMeshRef;
    use hyperactor_mesh::mesh_id::HostMeshId;
    use hyperactor_mesh::mesh_id::ProcMeshId;
    use hyperactor_mesh::proc_agent::PROC_AGENT_ACTOR_NAME;
    use hyperactor_mesh::proc_agent::ProcAgent;
    use hyperactor_mesh::proc_mesh::ProcMeshRef;
    use hyperactor_mesh::proc_mesh::ProcRef;
    use pyo3::IntoPyObjectExt;
    use pyo3::PyTypeInfo;

    use super::*;
    use crate::proc_mesh::PyProcMesh;
    use crate::runtime::monarch_with_gil_blocking;

    /// A distinct resolved proc mesh per `(instance, mesh)` pair, so a test can
    /// tell one filled slot from another.
    fn proc_mesh_ref(instance: u64, mesh: &str) -> ProcMeshRef {
        let proc_id = ProcId::new(
            Uid::Instance(instance, None),
            Some(Label::new("local").expect("test label should be valid")),
        );
        let proc_addr = ProcAddr::new(proc_id, ChannelAddr::Local(1).into());
        let agent: ActorRef<ProcAgent> =
            ActorRef::attest(proc_addr.actor_addr(PROC_AGENT_ACTOR_NAME));
        let proc_ref = ProcRef::new(proc_addr.clone(), 0, agent);
        let host_mesh = HostMeshRef::from_hosts(
            HostMeshId::singleton(Label::new("host").expect("test label should be valid")),
            vec![proc_addr],
        );
        ProcMeshRef::new_singleton(
            ProcMeshId::singleton(Label::new(mesh).expect("test label should be valid")),
            proc_ref,
            &host_mesh,
        )
        .expect("test proc mesh should be valid")
    }

    fn resolved_proc_mesh_ref() -> MeshRef {
        MeshRef::Proc(Box::new(proc_mesh_ref(1, "mesh")))
    }

    /// An already-complete Handle, so slot filling needs no producer scheduling.
    fn completed_handle(py: Python<'_>, value: Py<PyAny>) -> Py<PyHandle> {
        Py::new(py, PyHandle::from_value(value)).expect("Handle Python wrapper should allocate")
    }

    /// The Python object a resolved pending mesh hands back: the wrapper type
    /// the sender-side fill knows how to turn into a `MeshRef`.
    fn mesh_value(py: Python<'_>, mesh: &ProcMeshRef) -> Py<PyAny> {
        Py::new(py, PyProcMesh::new_ref(mesh.clone()))
            .expect("PyProcMesh should construct")
            .into_any()
    }

    /// `Result::expect_err` for a success type that is not `Debug`.
    fn expect_error<T>(result: PyResult<T>, context: &str) -> PyErr {
        match result {
            Ok(_) => panic!("{context}"),
            Err(error) => error,
        }
    }

    fn pickling_state(
        py: Python<'_>,
        buffer: Vec<u8>,
        mesh_references: Vec<Option<MeshRef>>,
        pending_mesh_fills: Vec<(usize, Py<PyHandle>)>,
    ) -> PicklingState {
        PicklingState {
            inner: Some(PicklingStateInner {
                buffer: Part::from(buffer),
                tensor_engine_references: VecDeque::new(),
                mesh_references: mesh_references.into(),
                pending_mesh_fills: pending_mesh_fills
                    .into_iter()
                    .map(|(index, handle)| {
                        (
                            index,
                            PendingMeshFill::Handle(handle.borrow(py).clone_ref()),
                        )
                    })
                    .collect(),
            }),
        }
    }

    fn pending_message(
        kind: PythonMessageKind,
        buffer: Vec<u8>,
        refs: Vec<MeshRef>,
    ) -> PendingMessage {
        PendingMessage::new(
            kind,
            PicklingState {
                inner: Some(PicklingStateInner {
                    buffer: Part::from(buffer),
                    tensor_engine_references: VecDeque::new(),
                    mesh_references: refs.into_iter().map(Some).collect(),
                    pending_mesh_fills: Vec::new(),
                }),
            },
        )
    }

    /// `payload_len` reports the pickled bytes only, so an out-of-band ref does
    /// not change it: the refs table rides beside the payload, not inside it.
    #[test]
    fn payload_len_counts_pickled_bytes_only() {
        let kind = PythonMessageKind::Result { rank: Some(7) };
        let buffer = vec![0, 1, 2, 3, 127, 128, 254, 255];

        for refs in [Vec::new(), vec![resolved_proc_mesh_ref()]] {
            assert_eq!(
                pending_message(kind.clone(), buffer.clone(), refs).payload_len(),
                8,
                "payload_len should be the length of the pickled buffer"
            );
        }
    }

    /// REPLY-2: `CallerContext::decode` installs its context for one scope and
    /// then restores exactly what was there before: on return, on error and on
    /// unwind, under nesting, and when the variable was unset or set.
    // `#[tokio::test]` because `Proc::direct` needs a runtime. The body has no
    // await, so every scope opens and closes on one thread.
    #[tokio::test]
    async fn caller_context_decode_installs_nests_and_restores() {
        use std::panic::AssertUnwindSafe;

        use hyperactor::Proc;
        use hyperactor::channel::ChannelTransport;
        use pyo3::exceptions::PyValueError;

        pyo3::Python::initialize();
        let instance = Proc::direct(ChannelTransport::Unix.any(), "caller_proc".to_string())
            .unwrap()
            .actor_instance::<PythonActor>("caller")
            .unwrap()
            .instance;
        monarch_with_gil_blocking(GilSite::Test, |py| -> PyResult<()> {
            // A real `Context`, and stand-ins that are any Python object.
            let outer = CallerContext::for_instance(py, instance)?;
            let inner = CallerContext(py.eval(c"object()", None, None)?.unbind());
            let previous = py.eval(c"object()", None, None)?;
            let var = context_var(py);
            let current = || var.call_method1("get", (py.None(),));
            // `get()` cannot tell unset from `None`; membership can.
            let is_set = || -> PyResult<bool> {
                py.import("contextvars")?
                    .call_method0("copy_context")?
                    .contains(&var)
            };
            assert!(!is_set()?, "the variable starts unset");

            outer.decode(py, |py| {
                // Repeated lookups inside the scope agree.
                for _ in 0..3 {
                    assert!(current()?.is(outer.0.bind(py)), "the context is installed");
                }

                inner.decode(py, |py| {
                    assert!(current()?.is(inner.0.bind(py)));
                    Ok(())
                })?;
                assert!(
                    current()?.is(outer.0.bind(py)),
                    "a nested scope must restore its parent",
                );

                let failed = inner.decode(py, |_| -> PyResult<()> {
                    Err(PyValueError::new_err("decode failed"))
                });
                assert!(failed.is_err());
                assert!(
                    current()?.is(outer.0.bind(py)),
                    "a scope that returns an error must restore its parent",
                );

                let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    inner.decode(py, |_| -> PyResult<()> { panic!("decode blew up") })
                }));
                assert!(unwound.is_err());
                assert!(
                    current()?.is(outer.0.bind(py)),
                    "a scope left by an unwind must restore its parent",
                );
                Ok(())
            })?;
            assert!(
                !is_set()?,
                "the outermost scope must restore the unset variable",
            );

            let token = var.call_method1("set", (&previous,))?;
            outer.decode(py, |_| Ok(()))?;
            assert!(current()?.is(&previous), "a set value must be restored");
            var.call_method1("reset", (token,))?;
            Ok(())
        })
        .expect("the scopes should run under the GIL");
    }

    #[tokio::test]
    async fn try_resolve_now_matches_async_resolution_with_resolved_refs() {
        let kind = PythonMessageKind::Result { rank: Some(7) };
        let buffer = vec![0, 1, 2, 3, 127, 128, 254, 255];

        for refs in [Vec::new(), vec![resolved_proc_mesh_ref()]] {
            let synchronous = match pending_message(kind.clone(), buffer.clone(), refs.clone())
                .try_resolve_now()
                .expect("zero-pending probe should succeed")
            {
                Ok(message) => message,
                Err(_) => panic!("zero-pending message should resolve synchronously"),
            };
            let asynchronous = pending_message(kind.clone(), buffer.clone(), refs)
                .resolve()
                .await
                .expect("zero-pending async resolution should succeed");

            assert_eq!(
                synchronous, asynchronous,
                "sync and async resolution should preserve kind, bytes, and refs"
            );
        }
    }

    /// `resolve` writes each pending mesh into the slot it reserved, leaving
    /// the slots it did not reserve and the pickled bytes alone.
    ///
    /// The two pending slots are nonadjacent, with an already-resolved slot
    /// between them, so filling them in the wrong order or appending instead of
    /// writing in place both produce a different table.
    #[tokio::test]
    async fn resolve_fills_nonadjacent_slots_in_place_without_touching_the_payload() {
        pyo3::Python::initialize();

        let first = proc_mesh_ref(11, "first");
        let already = proc_mesh_ref(22, "already");
        let second = proc_mesh_ref(33, "second");
        assert_ne!(
            first, second,
            "the two pending meshes must be distinguishable"
        );
        let payload: Vec<u8> = vec![0, 1, 2, 3, 127, 128, 254, 255];

        let state = monarch_with_gil_blocking(GilSite::Test, |py| {
            Ok::<_, PyErr>(pickling_state(
                py,
                payload.clone(),
                vec![None, Some(MeshRef::Proc(Box::new(already.clone()))), None],
                // Deliberately out of index order: an implementation that
                // ignored the index and filled successive empty slots would
                // produce the reverse table.
                vec![
                    (2, completed_handle(py, mesh_value(py, &second))),
                    (0, completed_handle(py, mesh_value(py, &first))),
                ],
            ))
        })
        .expect("building the pending state should succeed");

        let resolved = state.resolve().await.expect("resolution should succeed");
        let inner = resolved
            .inner
            .expect("a resolved state should still hold its inner");

        assert_eq!(
            inner.mesh_references,
            VecDeque::from(vec![
                Some(MeshRef::Proc(Box::new(first))),
                Some(MeshRef::Proc(Box::new(already))),
                Some(MeshRef::Proc(Box::new(second))),
            ]),
            "each pending mesh must land in the slot it reserved"
        );
        assert_eq!(
            &inner.take_buffer().into_bytes()[..],
            &payload[..],
            "resolution must not re-pickle: the payload bytes are carried through"
        );
    }

    /// `py_resolve` consumes its source before returning a Handle.
    #[tokio::test]
    async fn py_resolve_consumes_the_source_before_returning_its_handle() {
        pyo3::Python::initialize();

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let mesh = proc_mesh_ref(41, "consumed");
            let mut message = PendingMessage::new(
                PythonMessageKind::Result { rank: Some(7) },
                pickling_state(
                    py,
                    vec![1, 2, 3],
                    vec![None],
                    vec![(0, completed_handle(py, mesh_value(py, &mesh)))],
                ),
            );

            let handle = message
                .py_resolve()
                .expect("Handle construction should succeed");
            drop(handle);

            let second = expect_error(
                message.py_resolve(),
                "the source was consumed by the first call",
            );
            assert_eq!(
                second.value(py).to_string(),
                "PicklingState has already been consumed",
                "a second resolution must report the consumed source"
            );
            Ok::<_, PyErr>(())
        })
        .expect("test body should not fail");
    }

    /// A fill conversion error surfaces through the Handle, and the source
    /// stays consumed afterwards.
    #[tokio::test]
    async fn py_resolve_handle_surfaces_the_fill_error_and_leaves_the_source_consumed() {
        pyo3::Python::initialize();

        let (handle, mut message) = monarch_with_gil_blocking(GilSite::Test, |py| {
            let not_a_mesh = 41i64.into_py_any(py)?;
            let mut message = PendingMessage::new(
                PythonMessageKind::Result { rank: Some(7) },
                pickling_state(
                    py,
                    vec![1, 2, 3],
                    vec![None],
                    vec![(0, completed_handle(py, not_a_mesh))],
                ),
            );
            let handle = message.py_resolve()?;
            Ok::<_, PyErr>((handle, message))
        })
        .expect("construction should succeed");

        let error = tokio::time::timeout(std::time::Duration::from_secs(2), handle.wait_future())
            .await
            .expect("the Handle must finish within the test deadline")
            .expect_err("observing the Handle must surface the fill failure");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            assert!(
                error
                    .get_type(py)
                    .is(pyo3::exceptions::PyRuntimeError::type_object(py)),
                "the original exception type must survive the Handle boundary exactly, \
                 not merely as a subclass"
            );
            assert_eq!(
                error.value(py).to_string(),
                "pending pickle did not resolve to a mesh reference",
                "the original message must survive the Handle boundary"
            );

            let second = expect_error(
                message.py_resolve(),
                "a failed observation must not hand the source back",
            );
            assert_eq!(
                second.value(py).to_string(),
                "PicklingState has already been consumed",
            );
            Ok::<_, PyErr>(())
        })
        .expect("assertions should not fail");
    }

    /// A failure raised by a pending mesh producer, rather than by the
    /// conversion that follows it, is what the outer Handle reports.
    ///
    /// The pending Handle carries a failure with a message the conversion path
    /// cannot produce, so the sibling conversion-error test cannot be what this
    /// one is measuring.
    #[tokio::test]
    async fn py_resolve_handle_surfaces_a_failed_pending_handle_error() {
        pyo3::Python::initialize();

        let (outer_handle, mut outer) = monarch_with_gil_blocking(GilSite::Test, |py| {
            let (publisher, pending) = PyHandle::pending();
            publisher.publish(Err(pyo3::exceptions::PyRuntimeError::new_err(
                "pending mesh producer failed",
            )));
            let handle = Py::new(py, pending)?;

            let mut outer = PendingMessage::new(
                PythonMessageKind::Result { rank: Some(7) },
                pickling_state(py, vec![1, 2, 3], vec![None], vec![(0, handle)]),
            );
            let handle = outer.py_resolve()?;
            Ok::<_, PyErr>((handle, outer))
        })
        .expect("construction should succeed");

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            outer_handle.wait_future(),
        )
        .await
        .expect("the outer Handle must finish within the test deadline")
        .expect_err("the failed producer must fail the outer resolution");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            assert!(
                error
                    .get_type(py)
                    .is(pyo3::exceptions::PyRuntimeError::type_object(py)),
                "the producer's exception type must survive both Handle boundaries"
            );
            assert_eq!(
                error.value(py).to_string(),
                "pending mesh producer failed",
                "the outer Handle must report the producer's own failure, not a \
                 conversion failure raised after a successful await"
            );

            let second = expect_error(
                outer.py_resolve(),
                "a failed producer must not hand the source back",
            );
            assert_eq!(
                second.value(py).to_string(),
                "PicklingState has already been consumed",
            );
            Ok::<_, PyErr>(())
        })
        .expect("assertions should not fail");
    }

    /// An unfilled reserved slot remains an assembly error, and observing that
    /// error does not hand the consumed source back.
    #[tokio::test]
    async fn py_resolve_handle_surfaces_unfilled_slot_error_and_leaves_source_consumed() {
        pyo3::Python::initialize();

        let (handle, mut message) = monarch_with_gil_blocking(GilSite::Test, |py| {
            let mut message = PendingMessage::new(
                PythonMessageKind::Result { rank: Some(1) },
                pickling_state(py, vec![9], vec![None], vec![]),
            );
            let handle = message.py_resolve()?;
            Ok::<_, PyErr>((handle, message))
        })
        .expect("construction should succeed");

        let error = tokio::time::timeout(std::time::Duration::from_secs(2), handle.wait_future())
            .await
            .expect("the Handle must finish within the test deadline")
            .expect_err("the unfilled slot must fail message assembly");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            assert!(
                error
                    .get_type(py)
                    .is(pyo3::exceptions::PyRuntimeError::type_object(py)),
                "the assembly error must remain exactly PyRuntimeError"
            );
            assert_eq!(
                error.value(py).to_string(),
                "mesh reference slot was never filled",
                "an unfilled reserved slot must retain its diagnostic"
            );

            let second = expect_error(
                message.py_resolve(),
                "an assembly failure must not hand the source back",
            );
            assert_eq!(
                second.value(py).to_string(),
                "PicklingState has already been consumed",
            );
            Ok::<_, PyErr>(())
        })
        .expect("assertions should not fail");
    }

    /// `py_resolve` starts waiting on a pending handle, and dropping its
    /// returned observer does not cancel that wait.
    ///
    /// The pending Handle's observer count is the witness: the fill holds a
    /// clone, and `Handle::wait_future()` holds the core for the life of the
    /// waiter (HDL-23). The original Handle stays alive to keep the baseline
    /// stable after the returned observer is dropped.
    #[tokio::test]
    async fn py_resolve_starts_resolution_and_survives_returned_handle_drop() {
        pyo3::Python::initialize();

        let (publisher, pending_handle, baseline, mut message) =
            monarch_with_gil_blocking(GilSite::Test, |py| {
                let (publisher, pending) = PyHandle::pending();
                let handle = Py::new(py, pending)?;
                let baseline = handle.borrow(py).observer_count_for_test();

                let mut message = PendingMessage::new(
                    PythonMessageKind::Result { rank: Some(7) },
                    pickling_state(
                        py,
                        vec![1, 2, 3],
                        vec![None],
                        vec![(0, handle.clone_ref(py))],
                    ),
                );

                let observer = message.py_resolve()?;
                drop(observer);
                Ok::<_, PyErr>((publisher, handle, baseline, message))
            })
            .expect("construction should succeed");
        let observers = || {
            monarch_with_gil_blocking(GilSite::Test, |py| {
                pending_handle.borrow(py).observer_count_for_test()
            })
        };

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while observers() <= baseline + 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("resolution must start and retain a waiter after its observer is dropped");
        assert_eq!(
            observers(),
            baseline + 2,
            "the fill holds one observer and its active waiter holds another"
        );

        let value = monarch_with_gil_blocking(GilSite::Test, |py| {
            Ok::<_, PyErr>(mesh_value(py, &proc_mesh_ref(44, "pending")))
        })
        .expect("the pending mesh value should construct");
        publisher.publish(Ok(value));

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while observers() != baseline {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the detached resolver must finish and release its waiter");

        monarch_with_gil_blocking(GilSite::Test, |py| {
            let second = expect_error(
                message.py_resolve(),
                "the source was consumed by the first call",
            );
            assert_eq!(
                second.value(py).to_string(),
                "PicklingState has already been consumed",
            );
        });
        drop(pending_handle);
    }
}
