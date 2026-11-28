/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use hyperactor::ActorAddr;
use hyperactor::Instance;
use hyperactor::accum::Accumulator;
use hyperactor::accum::CommReducer;
use hyperactor::accum::ReducerFactory;
use hyperactor::accum::ReducerSpec;
use hyperactor::id::Label;
use hyperactor::mailbox::OncePortReceiver;
use hyperactor::mailbox::PortReceiver;
use hyperactor_mesh::value_mesh::ValueOverlay;
use hyperactor_mesh::value_mesh::rle;
use monarch_types::py_global;
use ndslice::Extent;
use ndslice::Shape;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3::types::PyTuple;
use serde_multipart::Part;
use typeuri::Named;

use crate::actor::MeshRef;
use crate::actor::MethodSpecifier;
use crate::actor::PythonActor;
use crate::actor::PythonMessage;
use crate::actor::PythonMessageKind;
use crate::actor::PythonResponseMessage;
use crate::actor_mesh::AllOrChoose;
use crate::actor_mesh::PythonActorMesh;
use crate::actor_mesh::SupervisableActorMesh;
use crate::actor_mesh::to_all_or_choose;
use crate::handle::ObserverLoss;
use crate::handle::PyHandle;
use crate::handle::ReceiveOutcome;
use crate::handle::Reconstruct;
use crate::mailbox::EitherPortRef;
use crate::mailbox::PythonOncePortRef;
use crate::mailbox::PythonPortRef;
use crate::metrics::ENDPOINT_BROADCAST_ERROR;
use crate::metrics::ENDPOINT_BROADCAST_THROUGHPUT;
use crate::metrics::ENDPOINT_CALL_ERROR;
use crate::metrics::ENDPOINT_CALL_LATENCY_US_HISTOGRAM;
use crate::metrics::ENDPOINT_CALL_ONE_ERROR;
use crate::metrics::ENDPOINT_CALL_ONE_LATENCY_US_HISTOGRAM;
use crate::metrics::ENDPOINT_CALL_ONE_THROUGHPUT;
use crate::metrics::ENDPOINT_CALL_THROUGHPUT;
use crate::metrics::ENDPOINT_CHOOSE_ERROR;
use crate::metrics::ENDPOINT_CHOOSE_LATENCY_US_HISTOGRAM;
use crate::metrics::ENDPOINT_CHOOSE_THROUGHPUT;
use crate::metrics::ENDPOINT_MESSAGE_SIZE_HISTOGRAM;
use crate::metrics::ENDPOINT_STREAM_ERROR;
use crate::metrics::ENDPOINT_STREAM_LATENCY_US_HISTOGRAM;
use crate::metrics::ENDPOINT_STREAM_THROUGHPUT;
use crate::metrics::EndpointAttrs;
use crate::metrics::UNKNOWN;
use crate::pickle::CallerContext;
use crate::pickle::PendingMessage;
use crate::pickle::unpickle_reply;
use crate::runtime::GilSite;
use crate::runtime::monarch_with_gil;
use crate::runtime::monarch_with_gil_blocking;
use crate::shape::PyExtent;
use crate::shape::PyShape;
use crate::supervision::Supervisable;
use crate::supervision::SupervisionError;
use crate::traceback::current_traceback;
use crate::value_mesh::PyValueMesh;

py_global!(
    create_endpoint_message,
    "monarch._src.actor.actor_mesh",
    "_create_endpoint_message"
);
py_global!(
    dispatch_actor_rref,
    "monarch._src.actor.actor_mesh",
    "_dispatch_actor_rref"
);
py_global!(make_future, "monarch._src.actor.future", "Future");

/// The type of endpoint operation being performed.
///
/// Used to select the appropriate telemetry metrics for each operation type.
#[derive(Clone, Copy, Debug)]
pub(crate) enum EndpointAdverb {
    Call,
    CallOne,
    Choose,
    Stream,
    Broadcast,
}

impl EndpointAdverb {
    fn as_str(self) -> &'static str {
        match self {
            Self::Call => "call",
            Self::CallOne => "call_one",
            Self::Choose => "choose",
            Self::Stream => "stream",
            Self::Broadcast => "broadcast",
        }
    }
}

/// RAII guard for recording endpoint call telemetry.
///
/// Records latency on drop, similar to Python's `@_with_telemetry` decorator.
/// Call `mark_error()` before dropping to also record an error.
pub struct RecordEndpointGuard {
    start: tokio::time::Instant,
    attrs: Arc<EndpointAttrs>,
    adverb: EndpointAdverb,
    error_occurred: Cell<bool>,
}

impl RecordEndpointGuard {
    fn new(start: tokio::time::Instant, attrs: Arc<EndpointAttrs>, adverb: EndpointAdverb) -> Self {
        let attributes = attrs.as_slice();
        match adverb {
            EndpointAdverb::Call => {
                ENDPOINT_CALL_THROUGHPUT.add(1, attributes);
            }
            EndpointAdverb::CallOne => {
                ENDPOINT_CALL_ONE_THROUGHPUT.add(1, attributes);
            }
            EndpointAdverb::Choose => {
                ENDPOINT_CHOOSE_THROUGHPUT.add(1, attributes);
            }
            EndpointAdverb::Stream | EndpointAdverb::Broadcast => {
                // Throughput already recorded at the call site
            }
        }

        Self {
            start,
            attrs,
            adverb,
            error_occurred: Cell::new(false),
        }
    }

    fn mark_error(&self) {
        self.error_occurred.set(true);
    }
}

impl Drop for RecordEndpointGuard {
    fn drop(&mut self) {
        let attributes = self.attrs.as_slice();
        let duration_us = self.start.elapsed().as_micros();

        match self.adverb {
            EndpointAdverb::Call => {
                ENDPOINT_CALL_LATENCY_US_HISTOGRAM.record(duration_us as f64, attributes);
            }
            EndpointAdverb::CallOne => {
                ENDPOINT_CALL_ONE_LATENCY_US_HISTOGRAM.record(duration_us as f64, attributes);
            }
            EndpointAdverb::Choose => {
                ENDPOINT_CHOOSE_LATENCY_US_HISTOGRAM.record(duration_us as f64, attributes);
            }
            EndpointAdverb::Stream => {
                ENDPOINT_STREAM_LATENCY_US_HISTOGRAM.record(duration_us as f64, attributes);
            }
            EndpointAdverb::Broadcast => {}
        }

        if self.error_occurred.get() {
            match self.adverb {
                EndpointAdverb::Call => {
                    ENDPOINT_CALL_ERROR.add(1, attributes);
                }
                EndpointAdverb::CallOne => {
                    ENDPOINT_CALL_ONE_ERROR.add(1, attributes);
                }
                EndpointAdverb::Choose => {
                    ENDPOINT_CHOOSE_ERROR.add(1, attributes);
                }
                EndpointAdverb::Stream => {
                    ENDPOINT_STREAM_ERROR.add(1, attributes);
                }
                EndpointAdverb::Broadcast => {}
            }
        }
    }
}

/// Send-safe RAII guard for an OTEL-style endpoint span.
///
/// We only need endpoint spans for telemetry slices, not for `tracing` context
/// propagation. So this guard emits synthetic trace events directly into the
/// unified telemetry dispatcher instead of holding a real `tracing::Span`
/// across `.await` points.
pub(crate) struct SpanGuard {
    id: u64,
}

impl SpanGuard {
    fn actor_endpoint(
        name: &'static str,
        actor_id: &ActorAddr,
        mesh: &str,
        method: &str,
        correlation_id: u64,
    ) -> Self {
        Self {
            id: hyperactor_telemetry::start_user_span(
                name,
                hyperactor_telemetry::sinks::perfetto::ENDPOINT_TELEMETRY_TARGET,
                [
                    (
                        "actor_id",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::Str(
                            actor_id.to_string(),
                        ),
                    ),
                    (
                        "mesh",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::Str(mesh.to_string()),
                    ),
                    (
                        "method",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::Str(method.to_string()),
                    ),
                    (
                        "correlation_id",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::U64(correlation_id),
                    ),
                ],
            ),
        }
    }

    fn remote(
        name: &'static str,
        actor_id: &ActorAddr,
        call_name: &str,
        correlation_id: u64,
    ) -> Self {
        Self {
            id: hyperactor_telemetry::start_user_span(
                name,
                hyperactor_telemetry::sinks::perfetto::ENDPOINT_TELEMETRY_TARGET,
                [
                    (
                        "actor_id",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::Str(
                            actor_id.to_string(),
                        ),
                    ),
                    (
                        "call_name",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::Str(
                            call_name.to_string(),
                        ),
                    ),
                    (
                        "correlation_id",
                        hyperactor_telemetry::trace_dispatcher::FieldValue::U64(correlation_id),
                    ),
                ],
            ),
        }
    }
}

impl Drop for SpanGuard {
    fn drop(&mut self) {
        hyperactor_telemetry::end_user_span(self.id);
    }
}

/// Identify which endpoint call failed when supervision reports an actor failure.
///
/// `call()`, `call_one()` and `choose()` start reply collectors (Rust tasks that
/// wait for replies and produce the returned Future's result). A supervision
/// failure can end that wait before a reply arrives. This helper adds the called
/// endpoint's name to the Python exception so the caller can see which call
/// failed. If no name is available, or `err` is not a `SupervisionError`, return
/// the original error unchanged.
///
/// This is async so the collector can wait its turn to acquire the GIL through
/// `monarch_with_gil`. Inspecting and annotating the Python exception needs the
/// GIL; using `monarch_with_gil_blocking` would let every waiting collector block
/// a Tokio worker. `monarch_with_gil` queues those collectors asynchronously,
/// leaving their workers available for other work. The collector at the front
/// can still block acquiring the GIL; annotation runs without an `await` once
/// the GIL is held. This helper does not spawn a task.
async fn supervision_error_to_pyerr(err: PyErr, qualified_endpoint_name: &Option<String>) -> PyErr {
    match qualified_endpoint_name {
        Some(endpoint) => {
            let endpoint = endpoint.clone();
            monarch_with_gil(GilSite::Supervise, move |py| {
                SupervisionError::set_endpoint_on_err(py, err, endpoint)
            })
            .await
        }
        None => err,
    }
}

/// An endpoint reply already taken from its port, before rebuilding its Python object.
/// Each variant holds the pickled payload (`Part`) and the mesh references
/// carried separately from those bytes (`Vec<MeshRef>`).
enum Reply {
    /// A successful return; the payload contains the serialized Python value.
    Value(Part, Vec<MeshRef>),
    /// A failed call; the payload contains the serialized exception the endpoint raised.
    Exception(Part, Vec<MeshRef>),
}

/// A successful single-actor reply retained as bytes until a Handle is observed.
/// The caller's context belongs to the reply, not to the thread that rebuilds it.
pub(crate) struct EndpointReply {
    /// Pickled return value; attempts clone its shared byte buffers.
    message: Part,
    /// Mesh references sent separately from the pickled bytes.
    refs: Vec<MeshRef>,
    /// Context of the actor that made the call; the reply unpickles in it
    /// (REPLY-1, see `pickle.rs`).
    caller: CallerContext,
}

impl Reconstruct for EndpointReply {
    fn reconstruct(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        // Unpickle cloned components through the shared helper. A failed
        // attempt cannot consume the original bytes or reference table.
        unpickle_reply(
            py,
            self.message.clone(),
            self.refs.iter().cloned(),
            &self.caller,
        )
    }
}

/// A successful collection and its still-open telemetry boundary.
/// Python closes that boundary before raw publication; a native caller keeps it
/// through decoding, without putting metrics guards in an ignored Handle.
pub(crate) struct CollectedEndpointReply {
    /// Successful reply, not yet unpickled.
    reply: EndpointReply,
    /// Records latency when this collection ends.
    record_guard: RecordEndpointGuard,
    /// Ends the endpoint span at the same boundary.
    span_guard: SpanGuard,
}

impl CollectedEndpointReply {
    /// Finish Python's send/collection measurement before retaining the bytes.
    fn into_raw(self) -> EndpointReply {
        self.reply
    }

    /// Native consumers decode on their future's driver and keep their existing
    /// end-of-decoding metrics boundary. This starts no Handle or Tokio task.
    async fn into_value(self) -> PyResult<Py<PyAny>> {
        let Self {
            reply,
            record_guard,
            span_guard,
        } = self;
        let _record_guard = record_guard;
        let _span_guard = span_guard;
        monarch_with_gil(GilSite::ReplyConvert, move |py| {
            unpickle_reply(py, reply.message, reply.refs, &reply.caller)
        })
        .await
    }
}

/// The serialized replies from every actor targeted by `call()`.
///
/// For a successful batch, the `Handle` retains this data until its first
/// observer builds a Python `ValueMesh`. Its replies unpickle in the context of
/// the actor that made the call, even if another thread observes the result.
struct EndpointReplyBatch {
    /// Shape of the `ValueMesh` to build.
    extent: Extent,
    /// Replies grouped into runs, ordered by rank. Each run covers adjacent
    /// ranks with identical responses, storing their pickle bytes and
    /// mesh-reference table once for the whole range.
    overlay: ValueOverlay<PythonResponseMessage>,
    /// The context of the actor that made the call; its replies unpickle in it
    /// (REPLY-1, see `pickle.rs`).
    caller: CallerContext,
}

impl Reconstruct for EndpointReplyBatch {
    /// Build a Python `ValueMesh` from the batch retained by the `Handle`.
    ///
    /// The `Handle` calls this under the GIL when an observer needs the result.
    /// It stores the returned `ValueMesh` or error for all observers to share.
    /// `Ok` always contains a `ValueMesh`; `Reconstruct` erases its type.
    ///
    /// If no reply carries mesh references, every cell starts as pickle bytes.
    /// Later, `ValueMesh.get()` unpickles the accessed cell and replaces its
    /// bytes with the Python object. A partially read mesh can contain both
    /// pickled cells and already-unpickled cells.
    ///
    /// If any reply carries mesh references, unpickle every reply run using
    /// its reference table and the calling actor's context before building
    /// the `ValueMesh`. All cells then contain Python objects from the start;
    /// later cell access does not need to unpickle them.
    ///
    /// Collection metrics ended before this batch entered the `Handle`,
    /// so pass no metrics guard here. Construction and unpickling errors
    /// are still returned normally.
    fn reconstruct(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        build_reply_mesh(py, self, None).map(Py::into_any)
    }
}

/// A successful reply batch with its latency and trace measurements still open.
///
/// Dropping `record_guard` records elapsed latency. Dropping `span_guard` ends
/// the endpoint's trace span. Keeping them here controls when those
/// measurements finish.
///
/// Python `call()` drops them in `into_raw()`, before storing the batch in the
/// `Handle`. Native `call_future()` keeps them through `ValueMesh` construction
/// in `into_value()`, so its measurements still include that construction.
pub(crate) struct CollectedEndpointReplyBatch {
    /// Collected reply bytes and mesh references, not yet a Python `ValueMesh`.
    reply: EndpointReplyBatch,
    /// Timer started when reply collection began. Drop records its elapsed
    /// time in `call()`'s latency histogram.
    record_guard: RecordEndpointGuard,
    /// Trace span for this `call()` invocation. It starts before sending the
    /// endpoint call to the target actors and ends when this guard is dropped.
    span_guard: SpanGuard,
}

impl CollectedEndpointReplyBatch {
    /// Finish Python `call()`'s timing and return the serialized batch.
    ///
    /// This consumes the wrapper. The reply moves out; Rust drops
    /// `record_guard` and `span_guard`, recording latency and ending the span
    /// before storing the batch in the `Handle`. No `ValueMesh` is built here.
    fn into_raw(self) -> EndpointReplyBatch {
        self.reply
    }

    /// Build the Python `ValueMesh` returned by `ActorEndpoint::call_future()`.
    ///
    /// `call_future()` awaits collection, then calls this for a successful
    /// batch. It must return a `ValueMesh`, not serialized data in a `Handle`.
    /// Python `call()` uses `into_raw()` and builds when an observer reads the
    /// `Handle`.
    ///
    /// Both paths use `build_reply_mesh()`: without mesh references, cells stay
    /// pickled until accessed; with references, all reply runs are unpickled
    /// before the `ValueMesh` is returned.
    ///
    /// The Rust caller polls this future as part of `call_future()`. Wait for
    /// the GIL, then call `build_reply_mesh()`; no extra task or `Handle` is
    /// created. Keep both timing guards until construction finishes, so native
    /// measurements still include building the `ValueMesh`.
    async fn into_value(self) -> PyResult<Py<PyAny>> {
        let Self {
            reply,
            record_guard,
            span_guard,
        } = self;
        // Keep the trace span open through the GIL wait and `ValueMesh` build.
        let _span_guard = span_guard;
        monarch_with_gil(GilSite::ReplyConvert, move |py| {
            // This batch contains only successful replies. Keep its timer until
            // construction ends, but skip the builder's remote-error scan.
            let _record_guard = record_guard;
            build_reply_mesh(py, &reply, None).map(Py::into_any)
        })
        .await
    }
}

/// Build a Python `ValueMesh` from the collected reply batch.
///
/// Python `call()` uses this when its successful result is first observed.
/// Native `call_future()` also uses it. The caller must hold the GIL.
///
/// For a successful batch, building the mesh and unpickling its contents are
/// separate steps:
///
/// - No mesh references anywhere: build cells containing pickle bytes.
///   Nothing is unpickled here. Reading a cell later unpickles that cell, in
///   the calling actor's context.
/// - Any mesh references: unpickle every run now, including runs without
///   references, then build cells containing Python objects. Reading those
///   cells later needs no unpickling. Lazy cells cannot carry the reference
///   tables needed to decode these replies, so this path decodes before
///   building the mesh.
///
/// If an observation is interrupted while unpickling a reference-bearing
/// batch, the original bytes and reference tables remain in `reply`. Another
/// observation can rebuild from that original batch, starting at the first run.
///
/// An actor may raise an exception instead of returning a value. That
/// exception is sent back as its reply. If the batch contains such a reply,
/// the Tokio task collecting `call()` replies calls this function once all
/// targeted actors have replied, without waiting for an observer.
///
/// Unpickling a reply here can also fail. That local error is distinct
/// from an exception sent by an actor.
///
/// Before unpickling, mark a supplied `record_guard` if any reply is a remote
/// exception. That actor failure is counted even if an earlier successful reply
/// fails to unpickle. Then process runs in rank order and return the first
/// error encountered. A local unpickling failure alone does not mark the guard.
/// Known-successful batches pass no guard and skip this remote-error scan.
fn build_reply_mesh(
    py: Python<'_>,
    reply: &EndpointReplyBatch,
    record_guard: Option<&RecordEndpointGuard>,
) -> PyResult<Py<PyValueMesh>> {
    // A supplied guard records remote failures before any reply is unpickled.
    // Known-successful callers pass `None`, so they skip this scan.
    if let Some(guard) = record_guard
        && reply
            .overlay
            .runs()
            .any(|(_, payload)| matches!(payload, PythonResponseMessage::Exception { .. }))
    {
        // Record the actor's failure independently of which error decoding
        // returns. A local unpickling error must not hide the actor's failure.
        guard.mark_error();
    }
    // Choose the cell representation for the entire mesh. Both return values
    // and exception replies can carry mesh-reference tables; either kind can
    // require the all-unpickled path below.
    let has_refs = reply.overlay.runs().any(|(_, payload)| {
        let (PythonResponseMessage::Result { refs, .. }
        | PythonResponseMessage::Exception { refs, .. }) = payload;
        !refs.is_empty()
    });
    // Reserve one cell per actor rank, not per run of identical replies.
    let expected_count = reply.extent.num_ranks();
    if !has_refs {
        // No reference tables are needed: successful replies remain pickled.
        let mut parts = Vec::with_capacity(expected_count);
        for (range, payload) in reply.overlay.runs() {
            match payload {
                PythonResponseMessage::Result { part, .. } => {
                    // Each rank in this run gets the same serialized reply.
                    // Clone the `Part` without unpickling it.
                    parts.extend(range.clone().map(|_| part.clone()));
                }
                PythonResponseMessage::Exception { .. } => {
                    // Exceptions cannot be stored as successful mesh cells.
                    // Unpickle the actor's exception and return it as `Err`.
                    // If unpickling fails, `?` returns that local error.
                    return Err(PyErr::from_value(
                        payload.decode(py, &reply.caller)?.into_bound(py),
                    ));
                }
            }
        }
        // `build_from_parts()` merges adjacent cells with equal pickle bytes.
        // Allocate the Python wrapper; `unbind()` returns an owned reference.
        // Reading a cell later unpickles it, in the calling actor's context.
        return Ok(PyValueMesh::build_from_parts(
            &reply.extent,
            parts,
            reply.caller.clone_ref(py),
        )?
        .into_pyobject(py)?
        .unbind());
    }

    // At least one reply needs a reference table. Unpickle every run now,
    // including runs without references, before building Python-object cells.
    let mut objects = Vec::with_capacity(expected_count);
    for (range, payload) in reply.overlay.runs() {
        match payload {
            PythonResponseMessage::Result { .. } => {
                // Reunite this reply's bytes and reference table, rebuilding
                // for the actor that made the call, not the observing thread.
                // `?` returns immediately if unpickling fails.
                let object = payload.decode(py, &reply.caller)?;
                // Decode once per run. Every rank in it shares the resulting
                // Python object; `clone_ref()` adds another reference to it.
                objects.extend(range.clone().map(|_| object.clone_ref(py)));
            }
            PythonResponseMessage::Exception { .. } => {
                // Return this actor's exception unless unpickling it fails.
                // Earlier local failures have already returned. The guard was
                // marked for remote exceptions before decoding began.
                return Err(PyErr::from_value(
                    payload.decode(py, &reply.caller)?.into_bound(py),
                ));
            }
        }
    }
    // `build_from_objects()` merges adjacent cells sharing the same Python
    // object, not merely equal objects. Allocate its Python wrapper and return
    // an owned reference; cell reads need no unpickling.
    Ok(PyValueMesh::build_from_objects(&reply.extent, objects)?
        .into_pyobject(py)?
        .unbind())
}

/// Take the next reply from an endpoint's port without unpickling its payload.
/// Both a return value and a remote exception arrive as Ok(Reply); the caller
/// reconstructs the Python object and handles an exception reply separately.
///
/// With a supervision monitor, wait for either a reply or an actor fault. A
/// fault wins if both are ready on the same poll. If the monitor reports no
/// error, continue waiting for the reply. Without a monitor, just wait on rx.
///
/// A supervision fault returns Err, annotated with the endpoint name when
/// supplied. A closed port returns EOFError; an unexpected message kind returns
/// ValueError. None of these errors is a serialized exception sent by the endpoint.
async fn collect_value(
    rx: &mut PortReceiver<PythonMessage>,
    supervision_monitor: &Option<Arc<dyn Supervisable>>,
    instance: &Instance<PythonActor>,
    qualified_endpoint_name: &Option<String>,
) -> PyResult<Reply> {
    enum RaceResult {
        Message(Box<PythonMessage>),
        SupervisionError(PyErr),
        RecvError(String),
    }

    let race_result = match supervision_monitor {
        Some(sup) => {
            tokio::select! {
                biased;
                result = sup.supervision_event(instance) => {
                    match result {
                        Some(err) => RaceResult::SupervisionError(err),
                        None => {
                            match rx.recv().await {
                                Ok(msg) => RaceResult::Message(Box::new(msg)),
                                Err(e) => RaceResult::RecvError(e.to_string()),
                            }
                        }
                    }
                }
                msg = rx.recv() => {
                    match msg {
                        Ok(m) => RaceResult::Message(Box::new(m)),
                        Err(e) => RaceResult::RecvError(e.to_string()),
                    }
                }
            }
        }
        _ => match rx.recv().await {
            Ok(msg) => RaceResult::Message(Box::new(msg)),
            Err(e) => RaceResult::RecvError(e.to_string()),
        },
    };

    match race_result {
        RaceResult::Message(boxed) => {
            let PythonMessage {
                kind,
                message,
                refs,
            } = *boxed;
            match kind {
                PythonMessageKind::Result { .. } => Ok(Reply::Value(message, refs)),
                PythonMessageKind::Exception { .. } => Ok(Reply::Exception(message, refs)),
                other => Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "unexpected message kind {:?}",
                    other
                ))),
            }
        }
        RaceResult::RecvError(e) => Err(pyo3::exceptions::PyEOFError::new_err(format!(
            "Port closed: {}",
            e
        ))),
        RaceResult::SupervisionError(err) => {
            Err(supervision_error_to_pyerr(err, qualified_endpoint_name).await)
        }
    }
}

// HOT PATH: Be mindful of performance when making changes here.
// To test how performance is affected by a change, run the RPC benchmarks in
// `monarch/python/benches/`.
/// Wait for the accumulated batch without constructing a Python `ValueMesh`.
/// Successful batches retain bytes and references for Python observation or
/// native construction. Batches with exceptions are processed here in order.
/// A supervision fault wins a simultaneous poll; a closed monitor is an error.
#[tracing::instrument(level = "debug", skip_all)]
async fn collect_valuemesh(
    extent: Extent,
    rx: OncePortReceiver<PythonMessage>,
    attrs: Arc<EndpointAttrs>,
    supervision_monitor: Option<Arc<dyn Supervisable>>,
    instance: Instance<PythonActor>,
    caller: CallerContext,
    qualified_endpoint_name: Option<String>,
    span_guard: SpanGuard,
) -> PyResult<CollectedEndpointReplyBatch> {
    let start = tokio::time::Instant::now();

    let record_guard = RecordEndpointGuard::new(start, attrs, EndpointAdverb::Call);

    enum RaceResult {
        Collected(Box<PythonMessage>),
        SupervisionError(PyErr),
        RecvError(String),
    }

    let race_result = match &supervision_monitor {
        Some(sup) => {
            tokio::select! {
                biased;
                result = sup.supervision_event(&instance) => {
                    match result {
                        Some(err) => RaceResult::SupervisionError(err),
                        None => RaceResult::RecvError(
                            "supervision monitor closed unexpectedly".to_string()
                        ),
                    }
                }
                batch = rx.recv() => {
                    match batch {
                        Ok(b) => RaceResult::Collected(Box::new(b)),
                        Err(e) => RaceResult::RecvError(e.to_string()),
                    }
                }
            }
        }
        None => match rx.recv().await {
            Ok(batch) => RaceResult::Collected(Box::new(batch)),
            Err(e) => RaceResult::RecvError(e.to_string()),
        },
    };

    match race_result {
        RaceResult::Collected(boxed) => {
            let msg = *boxed;
            let overlay = msg.into_overlay().map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "failed to extract overlay from collected responses: {e}"
                ))
            })?;
            let all_success = overlay
                .runs()
                .all(|(_, payload)| matches!(payload, PythonResponseMessage::Result { .. }));
            let reply = EndpointReplyBatch {
                extent,
                overlay,
                caller,
            };
            if all_success {
                return Ok(CollectedEndpointReplyBatch {
                    reply,
                    record_guard,
                    span_guard,
                });
            }
            // Keep errors on the collection worker, in the existing run order.
            // Move the guard into the closure: its `Cell` is `Send`, but not
            // `Sync`.
            let _span_guard = span_guard;
            monarch_with_gil(GilSite::ReplyConvert, move |py| {
                build_reply_mesh(py, &reply, Some(&record_guard))?;
                unreachable!("a batch containing an exception cannot build successfully")
            })
            .await
        }
        RaceResult::RecvError(e) => {
            record_guard.mark_error();
            Err(pyo3::exceptions::PyEOFError::new_err(format!(
                "Port closed: {}",
                e
            )))
        }
        RaceResult::SupervisionError(err) => {
            record_guard.mark_error();
            Err(supervision_error_to_pyerr(err, &qualified_endpoint_name).await)
        }
    }
}

/// Receive one endpoint reply, retaining its response port and caller span until
/// completion or drop. Collection metrics start when this future is first polled.
/// Return successful bytes with their telemetry guards; Python calls drop those
/// guards at raw publication, while native callers retain them through unpickling.
/// Remote exceptions are rebuilt here and never enter the raw carrier.
async fn collect_endpoint_reply(
    mut receiver: PortReceiver<PythonMessage>,
    attrs: Arc<EndpointAttrs>,
    supervision_monitor: Option<Arc<dyn Supervisable>>,
    instance: Instance<PythonActor>,
    caller: CallerContext,
    qualified_endpoint_name: Option<String>,
    adverb: EndpointAdverb,
    span_guard: SpanGuard,
) -> PyResult<CollectedEndpointReply> {
    let start = tokio::time::Instant::now();

    let record_guard = RecordEndpointGuard::new(start, attrs, adverb);

    let collected = collect_value(
        &mut receiver,
        &supervision_monitor,
        &instance,
        &qualified_endpoint_name,
    )
    .await;
    match collected {
        Ok(Reply::Value(message, refs)) => Ok(CollectedEndpointReply {
            reply: EndpointReply {
                message,
                refs,
                caller,
            },
            record_guard,
            span_guard,
        }),
        Ok(Reply::Exception(message, refs)) => {
            record_guard.mark_error();
            monarch_with_gil(GilSite::Traceback, move |py| {
                let error = unpickle_reply(py, message, refs, &caller)?;
                Err(PyErr::from_value(error.into_bound(py)))
            })
            .await
        }
        Err(e) => {
            record_guard.mark_error();
            Err(e)
        }
    }
}

/// A streaming iterator that yields futures for each response from actors.
///
/// Implements Python's iterator protocol (`__iter__`/`__next__`) to yield
/// `Future` objects that resolve to individual actor responses.
#[pyclass(
    name = "ValueStream",
    module = "monarch._rust_bindings.monarch_hyperactor.endpoint"
)]
pub struct PyValueStream {
    receiver: Arc<tokio::sync::Mutex<PortReceiver<PythonMessage>>>,
    /// Supervisor for monitoring actor health during streaming.
    supervision_monitor: Option<Arc<dyn Supervisable>>,
    instance: Instance<PythonActor>,
    /// Context of the actor that made the call; each item unpickles in it
    /// (REPLY-1, see `pickle.rs`).
    caller: CallerContext,
    remaining: AtomicUsize,
    attrs: Arc<EndpointAttrs>,
    qualified_endpoint_name: Option<String>,
    start: tokio::time::Instant,
    future_class: Py<PyAny>,
}

#[pymethods]
impl PyValueStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Reserve one stream reply slot and return a Future backed by a deferred Handle.
    ///
    /// Creating the item starts no work and leaves the shared reply queue untouched.
    /// First observation takes the next queued reply, waiting if needed, and unpickles
    /// it. An item dropped without observation still uses up its reserved slot.
    /// Return None once all slots have been reserved, ending Python iteration.
    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let remaining = self.remaining.load(Ordering::Relaxed);
        if remaining == 0 {
            return Ok(None);
        }
        // Reserve this item's slot now. The item takes a reply from the queue
        // only when its Future is first observed, so an item dropped without
        // being observed still uses up its slot: once `remaining` reaches zero
        // the stream ends, and one reply stays in the queue, unread, until the
        // stream is dropped. The user docs for `stream()` and `ValueStream`
        // warn about this.
        self.remaining.store(remaining - 1, Ordering::Relaxed);

        let receiver = self.receiver.clone();
        let supervision_monitor = self.supervision_monitor.clone();
        let instance = self.instance.clone_for_py();
        let caller = self.caller.clone_ref(py);
        let qualified_endpoint_name = self.qualified_endpoint_name.clone();
        let start = self.start;
        let attrs = self.attrs.clone();

        // Construct a future without executing its body or spawning a task.
        // When the item is first observed, the body takes the next reply from
        // the stream's queue, waiting if necessary, and unpickles it.
        let collector = async move {
            let record_guard = RecordEndpointGuard::new(start, attrs, EndpointAdverb::Stream);

            let mut rx_guard = receiver.lock().await;

            let collected = collect_value(
                &mut rx_guard,
                &supervision_monitor,
                &instance,
                &qualified_endpoint_name,
            )
            .await;
            // A received reply has left the queue but its Python object is not rebuilt yet.
            // ReceiveOutcome::decode separates the reply's value/error from a signal
            // interrupting main-thread unpickling. It retains that message for retry
            // on Tokio, rather than lose it or take another reply (HDL-26).
            match collected {
                Ok(Reply::Value(message, refs)) => {
                    // Unpickle a successful reply on the thread polling this receive.
                    // For get() driving the item inline, that is the calling thread;
                    // acquire the GIL here rather than schedule another task.
                    monarch_with_gil_blocking(GilSite::ReplyConvert, move |py| {
                        // Supply the owned pickle payload and mesh-reference table.
                        // On Python's main thread, decode retains them for a retry
                        // if a signal interrupts the unpickling attempt.
                        ReceiveOutcome::decode(
                            py,
                            GilSite::ReplyConvert,
                            (message, refs),
                            move |py, (message, refs)| {
                                // Reconstruct the value for the calling actor. map(Ok)
                                // gives Ok(Ok(value)) on success; an unpickling failure
                                // remains the outer Err for decode to handle.
                                unpickle_reply(py, message, refs, &caller).map(Ok)
                            },
                        )
                    })
                }
                Ok(Reply::Exception(message, refs)) => {
                    // Count the remote endpoint failure in the stream's metrics.
                    record_guard.mark_error();
                    // Reconstructing an exception uses the asynchronous GIL helper.
                    monarch_with_gil(GilSite::Traceback, move |py| {
                        ReceiveOutcome::decode(
                            py,
                            GilSite::Traceback,
                            (message, refs),
                            move |py, (message, refs)| {
                                // Rebuild the exception object. If unpickling fails,
                                // ? returns an outer Err for decode to classify.
                                let error = unpickle_reply(py, message, refs, &caller)?;
                                // Ok(Err(...)) means the reply was decoded successfully
                                // but carries a remote exception. Even a remote
                                // KeyboardInterrupt is an outcome, not an interruption
                                // of this observer's unpickling.
                                Ok(Err(PyErr::from_value(error.into_bound(py))))
                            },
                        )
                    })
                    .await
                }
                Err(e) => {
                    // Receiving or supervision failed before there was a payload
                    // to unpickle. Complete the Handle with that error directly.
                    record_guard.mark_error();
                    ReceiveOutcome::Outcome(Err(e))
                }
            }
        };
        // Store the receive-and-unpickle future without starting it; the Handle's
        // first accepted observation starts that work (HDL-24). Capture the optional
        // creation stack now, so an unobserved error points to item creation,
        // not a later get() or await. Continue applies only after start: a started
        // stream receive keeps running even if every observer disappears (HDL-23).
        let handle =
            PyHandle::deferred(py, collector, current_traceback()?, ObserverLoss::Continue);

        // Wrap the Handle in Python's public Future type. _from_handle stores
        // the Handle without observing it, so the receive remains unstarted.
        let future = self
            .future_class
            .call_method1(py, "_from_handle", (handle,))?;
        // Some yields this item; None would tell Python that iteration has ended.
        Ok(Some(future))
    }
}

/// Give Python callers a public `Future` for an endpoint call's result.
///
/// `call()`, `call_one()` and `choose()` have already sent the request and
/// scheduled a Rust future to collect replies on Tokio. The input Handle
/// observes that future's result. `Future._from_handle` stores the Handle in a
/// Python `Future`, giving callers `.get()` and `await`.
///
/// Return the Python `Future` as `Py<PyAny>`, or propagate a Python error if
/// wrapping fails. Dropping the Future, or failing to construct it, does not
/// cancel the running reply collection.
fn wrap_in_future(py: Python<'_>, handle: PyHandle) -> PyResult<Py<PyAny>> {
    let future = make_future(py).call_method1("_from_handle", (handle,))?;
    Ok(future.unbind())
}

/// Trait that defines the core operations an endpoint must provide.
/// Both ActorEndpoint and RemoteEndpoint implement this trait.
pub(crate) trait Endpoint {
    /// Get the extent of the endpoint's targets.
    fn get_extent(&self, py: Python<'_>) -> PyResult<Extent>;

    /// Get the method name for this endpoint.
    fn get_method_name(&self) -> &str;

    /// The attributes every metric recorded for this endpoint carries. Built
    /// once per endpoint; the adverbs hand a clone to the tasks that outlive
    /// the borrow of `self`.
    fn metric_attrs(&self) -> &Arc<EndpointAttrs>;

    /// Create and send a message with the given args/kwargs.
    fn send_message<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        selection: AllOrChoose,
        instance: &Instance<PythonActor>,
        correlation_id: Option<u64>,
    ) -> PyResult<()>;

    /// Like `send_message` but stamps `caller_headers` onto the
    /// outgoing request envelope. Implementations that can carry
    /// headers override this; the default delegates to `send_message`
    /// and drops them.
    fn send_message_with_headers<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        selection: AllOrChoose,
        instance: &Instance<PythonActor>,
        _caller_headers: hyperactor_config::Flattrs,
        correlation_id: Option<u64>,
    ) -> PyResult<()> {
        self.send_message(
            py,
            args,
            kwargs,
            port_ref,
            selection,
            instance,
            correlation_id,
        )
    }

    /// Build the operation-context envelope headers to stamp on an
    /// outgoing request for this endpoint invocation. The result is
    /// empty when the endpoint cannot supply a qualified name
    /// (e.g. `RemoteEndpoint`'s `get_qualified_name` returns `None`),
    /// in which case callers see the unchanged dispatch surface.
    fn build_operation_context_headers(
        &self,
        adverb: EndpointAdverb,
    ) -> hyperactor_config::Flattrs {
        let adverb_str = adverb.as_str();
        let attrs = crate::operation_context::build_operation_context_attrs(
            self.get_qualified_name(),
            Some(adverb_str),
        );
        let mut headers = hyperactor_config::Flattrs::new();
        crate::operation_context::stamp_operation_context(&mut headers, &attrs);
        headers
    }

    /// Get the supervision_monitor for this endpoint (if any).
    fn get_supervision_monitor(&self) -> Option<Arc<dyn Supervisable>>;

    /// Get the qualified endpoint name for error messages (if any).
    fn get_qualified_name(&self) -> Option<String>;

    /// Open an OTEL-style span for an endpoint invocation. Each impl attaches
    /// the fields the perfetto sink needs to synthesize the display name
    /// (`{mesh}.{method}.{adverb}` for ActorEndpoint, `{call_name}.{adverb}`
    /// for Remote) and route the slice to an actor-specific track. The adverb is the span name,
    /// so no formatting happens at the call site and the sink formats only when
    /// it renders the slice.
    fn enter_endpoint_span(
        &self,
        adverb: EndpointAdverb,
        actor_id: &ActorAddr,
        correlation_id: u64,
    ) -> SpanGuard;

    /// Record the context of the actor making this call. Its replies unpickle
    /// in it (REPLY-1, see `pickle.rs`).
    fn get_caller(&self, py: Python<'_>) -> PyResult<CallerContext> {
        CallerContext::capture(py)
    }

    fn open_response_port(
        &self,
        instance: &Instance<PythonActor>,
    ) -> (PythonPortRef, PortReceiver<PythonMessage>) {
        let (p, receiver) = instance.mailbox_for_py().open_port::<PythonMessage>();
        (PythonPortRef { inner: p.bind() }, receiver)
    }

    fn open_reduce_response_port(
        &self,
        instance: &Instance<PythonActor>,
    ) -> (PythonOncePortRef, OncePortReceiver<PythonMessage>) {
        let (p, receiver) = instance
            .mailbox_for_py()
            .open_reduce_port(PythonResponseMessageAccumulator);
        (PythonOncePortRef::from(p.bind()), receiver)
    }

    // HOT PATH: Be mindful of performance when making changes here.
    // To test how performance is affected by a change, run the RPC benchmarks in
    // `monarch/python/benches/`.
    /// Send the call to all actors now and return its owned reply collector.
    #[tracing::instrument(name = "call", level = "debug", skip_all)]
    fn call_batch_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<
        impl Future<Output = PyResult<CollectedEndpointReplyBatch>> + Send + 'static + use<Self>,
    > {
        let caller = self.get_caller(py)?;
        let instance = caller.instance(py)?;
        let correlation_id: u64 = fastrand::u64(..);
        let span_guard =
            self.enter_endpoint_span(EndpointAdverb::Call, instance.self_addr(), correlation_id);

        let extent = self.get_extent(py)?;
        let attrs = self.metric_attrs().clone();
        let (port_ref, receiver) = self.open_reduce_response_port(&instance);

        let supervision_monitor = self.get_supervision_monitor();
        let qualified_endpoint_name = self.get_qualified_name();

        let caller_headers = self.build_operation_context_headers(EndpointAdverb::Call);
        self.send_message_with_headers(
            py,
            args,
            kwargs,
            Some(EitherPortRef::Once(port_ref)),
            AllOrChoose::All,
            &instance,
            caller_headers,
            Some(correlation_id),
        )?;

        Ok(collect_valuemesh(
            extent,
            receiver,
            attrs,
            supervision_monitor,
            instance.clone_for_py(),
            caller,
            qualified_endpoint_name,
            span_guard,
        ))
    }

    /// Send now and build the `ValueMesh` on the native future's Rust driver.
    /// Unlike Python `call()`, this retains the end-of-construction
    /// measurement.
    fn call_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<impl Future<Output = PyResult<Py<PyAny>>> + Send + 'static + use<Self>> {
        let reply = self.call_batch_future(py, args, kwargs)?;
        Ok(async move { reply.await?.into_value().await })
    }

    /// Send this endpoint call to every actor in the mesh and start collecting
    /// replies before returning.
    ///
    /// Return a Python Future whose result is a ValueMesh of the actors' return
    /// values. Dropping the Future does not cancel the call or stop collection.
    /// A successful batch stays serialized until the first observer builds
    /// the `ValueMesh`. Later observers share it; ignored successes are not
    /// built.
    /// Ref-free elements remain pickled until accessed. If any reply carries
    /// mesh references, building unpickles all runs for the calling actor.
    fn call<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let reply = self.call_batch_future(py, args, kwargs)?;
        let handle = PyHandle::spawn_raw(
            async move { Ok(reply.await?.into_raw()) },
            current_traceback()?,
        );
        wrap_in_future(py, handle)
    }

    /// Send now and return the shared collection path for a single-actor reply.
    /// CallOne requires one actor; Choose selects uniformly from the mesh.
    /// Successful bytes retain the caller's context. Remote exceptions are
    /// decoded by the collector, before either Python or native observation.
    fn single_reply_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        adverb: EndpointAdverb,
    ) -> PyResult<impl Future<Output = PyResult<CollectedEndpointReply>> + Send + 'static + use<Self>>
    {
        let selection = match adverb {
            EndpointAdverb::CallOne => {
                let extent = self.get_extent(py)?;
                if extent.num_ranks() != 1 {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "call_one requires exactly 1 actor, but mesh has {}",
                        extent.num_ranks()
                    )));
                }
                AllOrChoose::All
            }
            EndpointAdverb::Choose => AllOrChoose::Choose,
            _ => unreachable!("single replies use call_one or choose"),
        };
        let caller = self.get_caller(py)?;
        let instance = caller.instance(py)?;
        let correlation_id: u64 = fastrand::u64(..);
        let span_guard = self.enter_endpoint_span(adverb, instance.self_addr(), correlation_id);
        let (port_ref, receiver) = self.open_response_port(&instance);

        let caller_headers = self.build_operation_context_headers(adverb);
        self.send_message_with_headers(
            py,
            args,
            kwargs,
            Some(EitherPortRef::Unbounded(port_ref)),
            selection,
            &instance,
            caller_headers,
            Some(correlation_id),
        )?;

        Ok(collect_endpoint_reply(
            receiver,
            self.metric_attrs().clone(),
            self.get_supervision_monitor(),
            instance.clone_for_py(),
            caller,
            self.get_qualified_name(),
            adverb,
            span_guard,
        ))
    }

    /// Send this endpoint call to one actor chosen uniformly at random from the
    /// mesh, and start collecting its reply before returning.
    ///
    /// Return a Python Future whose result is that actor's return value.
    /// Dropping the Future does not cancel the call or stop collection.
    /// Successful replies stay pickled until the first observer rebuilds the
    /// value; every later observer shares it. Ignored successes are not unpickled.
    ///
    /// Selection is independent for each call and does not account for actor load.
    /// Use `call_one()` on a single-actor slice when placement must be deterministic.
    fn choose<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let reply = self.single_reply_future(py, args, kwargs, EndpointAdverb::Choose)?;
        let handle = PyHandle::spawn_raw(
            async move { Ok(reply.await?.into_raw()) },
            current_traceback()?,
        );
        wrap_in_future(py, handle)
    }

    /// Require exactly one actor, send the call now and return its owned reply collector.
    fn call_one_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<impl Future<Output = PyResult<Py<PyAny>>> + Send + 'static + use<Self>> {
        let reply = self.single_reply_future(py, args, kwargs, EndpointAdverb::CallOne)?;
        Ok(async move { reply.await?.into_value().await })
    }

    /// Require exactly one actor, send now and collect its reply on Tokio.
    /// Return a Python Future that unpickles success on first observation and
    /// shares that result with later observers. Dropping it stops neither the
    /// call nor collection; an ignored successful reply is never unpickled.
    fn call_one<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let reply = self.single_reply_future(py, args, kwargs, EndpointAdverb::CallOne)?;
        let handle = PyHandle::spawn_raw(
            async move { Ok(reply.await?.into_raw()) },
            current_traceback()?,
        );
        wrap_in_future(py, handle)
    }

    /// Call the endpoint on all actors and return an iterator of Futures.
    fn stream<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let extent = self.get_extent(py)?;

        let caller = self.get_caller(py)?;
        let instance = caller.instance(py)?;
        let (port_ref, receiver) = self.open_response_port(&instance);

        let correlation_id: u64 = fastrand::u64(..);
        // Send-time caller span so the correlation id has a sender for the flow
        // arrow; without it the receiver spans are the only ones carrying the id.
        let _span_guard =
            self.enter_endpoint_span(EndpointAdverb::Stream, instance.self_addr(), correlation_id);
        let caller_headers = self.build_operation_context_headers(EndpointAdverb::Stream);
        self.send_message_with_headers(
            py,
            args,
            kwargs,
            Some(EitherPortRef::Unbounded(port_ref)),
            AllOrChoose::All,
            &instance,
            caller_headers,
            Some(correlation_id),
        )?;

        let actor_count = extent.num_ranks();
        let start = tokio::time::Instant::now();
        let supervision_monitor = self.get_supervision_monitor();
        let qualified_endpoint_name = self.get_qualified_name();
        let future_class = make_future(py).unbind();

        ENDPOINT_STREAM_THROUGHPUT.add(1, self.metric_attrs().as_slice());

        let stream = PyValueStream {
            receiver: Arc::new(tokio::sync::Mutex::new(receiver)),
            supervision_monitor,
            instance: instance.clone_for_py(),
            caller,
            remaining: AtomicUsize::new(actor_count),
            attrs: self.metric_attrs().clone(),
            qualified_endpoint_name,
            start,
            future_class,
        };

        Ok(stream.into_pyobject(py)?.unbind().into())
    }

    /// Send a message to all actors without waiting for responses (fire-and-forget).
    fn broadcast<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<()> {
        let instance = self.get_caller(py)?.instance(py)?;
        let correlation_id: u64 = fastrand::u64(..);
        let _span_guard = self.enter_endpoint_span(
            EndpointAdverb::Broadcast,
            instance.self_addr(),
            correlation_id,
        );
        let attributes = self.metric_attrs().as_slice();

        match self.send_message(
            py,
            args,
            kwargs,
            None,
            AllOrChoose::All,
            &instance,
            Some(correlation_id),
        ) {
            Ok(()) => {
                ENDPOINT_BROADCAST_THROUGHPUT.add(1, attributes);
                Ok(())
            }
            Err(e) => {
                ENDPOINT_BROADCAST_ERROR.add(1, attributes);
                Err(e)
            }
        }
    }
}

#[pyclass(
    name = "ActorEndpoint",
    module = "monarch._rust_bindings.monarch_hyperactor.endpoint"
)]
pub struct ActorEndpoint {
    inner: Arc<dyn SupervisableActorMesh>,
    shape: Shape,
    method: MethodSpecifier,
    mesh_name: String,
    signature: Option<Py<PyAny>>,
    proc_mesh: Option<Py<PyAny>>,
    propagator: Option<Py<PyAny>>,
    /// An endpoint outlives every invocation on it, so building its attributes
    /// once here keeps the per-invocation metrics allocation-free.
    attrs: Arc<EndpointAttrs>,
}

/// A Rust future that waits for endpoint replies and converts them into a
/// Python value, or returns a Python error. Rust callers can await it directly
/// without constructing a Python `Future`.
///
/// For `call`, `call_one` and `choose`, this future owns the reply receiver.
/// Dropping the Rust future closes its reply port; it does not cancel the
/// already-sent request.
///
/// Stream items share the stream's receiver. Dropping an unobserved item
/// leaves queued replies untouched. The reply port closes only when the last
/// owner of that shared receiver drops it.
pub type ReplyFuture = Pin<Box<dyn Future<Output = PyResult<Py<PyAny>>> + Send + 'static>>;

impl ActorEndpoint {
    /// Send to exactly one actor and return a native future for its reply.
    /// Argument validation and sending happen before this returns. The future owns
    /// the response port; dropping it does not cancel the already-sent call.
    pub fn call_one_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<ReplyFuture> {
        Ok(Box::pin(Endpoint::call_one_future(self, py, args, kwargs)?))
    }

    /// Send to all actors and return a native future for their ValueMesh of replies.
    /// Argument validation and sending happen before this returns. The future owns
    /// the response port; dropping it does not cancel the already-sent call.
    pub fn call_future<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<ReplyFuture> {
        Ok(Box::pin(Endpoint::call_future(self, py, args, kwargs)?))
    }

    // HOT PATH: Be mindful of performance when making changes here.
    // To test how performance is affected by a change, run the RPC benchmarks in
    // `monarch/python/benches/`.
    fn create_message<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        correlation_id: Option<u64>,
    ) -> PyResult<PendingMessage> {
        let port_ref_py: Py<PyAny> = match port_ref {
            Some(pr) => pr.clone().into_pyobject(py)?.unbind(),
            None => py.None(),
        };

        let result = create_endpoint_message(py).call1((
            self.method.clone(),
            self.signature
                .as_ref()
                .map_or_else(|| py.None(), |s| s.clone_ref(py)),
            args,
            kwargs
                .map_or_else(|| PyDict::new(py), |d| d.clone())
                .into_any(),
            port_ref_py,
            self.proc_mesh
                .as_ref()
                .map_or_else(|| py.None(), |p| p.clone_ref(py)),
            correlation_id,
        ))?;
        let mut pending: PyRefMut<'_, PendingMessage> = result.extract()?;
        let message = pending.take()?;

        ENDPOINT_MESSAGE_SIZE_HISTOGRAM.record(message.payload_len() as f64, self.attrs.as_slice());

        Ok(message)
    }
}

impl Endpoint for ActorEndpoint {
    fn get_extent(&self, _py: Python<'_>) -> PyResult<Extent> {
        Ok(self.shape.extent())
    }

    fn get_method_name(&self) -> &str {
        self.method.name()
    }

    fn metric_attrs(&self) -> &Arc<EndpointAttrs> {
        &self.attrs
    }

    fn send_message<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        selection: AllOrChoose,
        instance: &Instance<PythonActor>,
        correlation_id: Option<u64>,
    ) -> PyResult<()> {
        let message = self.create_message(py, args, kwargs, port_ref, correlation_id)?;
        self.inner.cast_unresolved(message, selection, instance)
    }

    fn send_message_with_headers<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        selection: AllOrChoose,
        instance: &Instance<PythonActor>,
        caller_headers: hyperactor_config::Flattrs,
        correlation_id: Option<u64>,
    ) -> PyResult<()> {
        let message = self.create_message(py, args, kwargs, port_ref, correlation_id)?;
        self.inner
            .cast_unresolved_with_headers(message, selection, instance, caller_headers)
    }

    fn get_supervision_monitor(&self) -> Option<Arc<dyn Supervisable>> {
        Some(self.inner.clone())
    }

    fn get_qualified_name(&self) -> Option<String> {
        Some(format!("{}.{}()", self.mesh_name, self.method.name()))
    }

    fn enter_endpoint_span(
        &self,
        adverb: EndpointAdverb,
        actor_id: &ActorAddr,
        correlation_id: u64,
    ) -> SpanGuard {
        let mesh = self.mesh_name.as_str();
        let method = self.get_method_name();
        SpanGuard::actor_endpoint(adverb.as_str(), actor_id, mesh, method, correlation_id)
    }
}

#[pymethods]
impl ActorEndpoint {
    /// Create a new ActorEndpoint.
    #[new]
    #[pyo3(signature = (actor_mesh, method, shape, mesh_name, signature=None, proc_mesh=None, propagator=None))]
    fn new(
        actor_mesh: PythonActorMesh,
        method: MethodSpecifier,
        shape: PyShape,
        mesh_name: String,
        signature: Option<Py<PyAny>>,
        proc_mesh: Option<Py<PyAny>>,
        propagator: Option<Py<PyAny>>,
    ) -> Self {
        // `mesh_name` is the raw name Python spawned the mesh under, so it takes
        // the same stripping that produced the actors' own label. Only the
        // metric is canonicalized; `mesh_name` keeps the user's spelling for
        // error messages and spans.
        let actor = Label::strip(&mesh_name);
        let attrs = Arc::new(EndpointAttrs::new(method.name(), Some(&actor)));
        Self {
            inner: actor_mesh.get_inner(),
            shape: shape.get_inner().clone(),
            method,
            mesh_name,
            signature,
            proc_mesh,
            propagator,
            attrs,
        }
    }

    /// Get the method specifier (used by actor_rref for tensor dispatch).
    #[getter]
    fn _name(&self) -> MethodSpecifier {
        self.method.clone()
    }

    /// Get the signature (used for argument checking in _dispatch_actor_rref).
    #[getter]
    fn _signature(&self, py: Python<'_>) -> Py<PyAny> {
        self.signature
            .clone()
            .unwrap_or_else(|| py.None().into_any())
    }

    /// Get the actor mesh (used by actor_rref for sending messages).
    #[getter]
    fn _actor_mesh(&self) -> PythonActorMesh {
        PythonActorMesh::from_impl(self.inner.clone())
    }

    /// Propagation method for tensor shape inference.
    /// Delegates to Python _do_propagate helper.
    fn _propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let do_propagate = py
            .import("monarch._src.actor.endpoint")?
            .getattr("_do_propagate")?;
        let propagator = self
            .propagator
            .as_ref()
            .map(|p| p.clone_ref(py).into_bound(py))
            .unwrap_or_else(|| py.None().into_bound(py));
        let cache = PyDict::new(py);
        do_propagate
            .call1((&propagator, args, kwargs, fake_args, fake_kwargs, cache))?
            .extract()
            .map_err(Into::into)
    }

    /// Propagation for fetch operations.
    /// Returns None if no propagator is provided, otherwise calls _propagate.
    fn _fetch_propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        if self.propagator.is_none() {
            return Ok(py.None());
        }
        self._propagate(py, args, kwargs, fake_args, fake_kwargs)
    }

    /// Propagation for pipe operations.
    /// Requires an explicit callable propagator.
    fn _pipe_propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        // Check if propagator is callable
        let is_callable = self
            .propagator
            .as_ref()
            .map(|p| p.bind(py).is_callable())
            .unwrap_or(false);
        if !is_callable {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Must specify explicit callable for pipe",
            ));
        }
        self._propagate(py, args, kwargs, fake_args, fake_kwargs)
    }

    /// Get the rref result by calling the Python dispatch helper.
    #[pyo3(signature = (*args, **kwargs))]
    fn rref<'py>(
        slf: PyRef<'py, Self>,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let kwargs_dict = kwargs.map_or_else(|| PyDict::new(py), |d| d.clone());

        // Call _dispatch_actor_rref(endpoint, args, kwargs)
        let result = dispatch_actor_rref(py).call1((slf.into_pyobject(py)?, args, kwargs_dict))?;

        Ok(result.unbind())
    }

    /// Send to every actor and start accumulating replies before returning.
    /// Its first observer builds the `ValueMesh`; later observers share it.
    /// Ref-free elements remain lazy. Ref-bearing batches are unpickled when
    /// built. Dropping the `Future` does not stop collection; ignored successes
    /// are not built.
    #[pyo3(signature = (*args, **kwargs), name = "call")]
    fn py_call<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, args, kwargs)
    }

    /// Sends a message to a randomly selected actor and waits for its result.
    ///
    /// Each call independently selects an actor uniformly at random. Selection does
    /// not account for actor load, so calls are balanced only across many calls. Use
    /// `call_one` on a slice of the mesh when placement must be deterministic.
    #[pyo3(signature = (*args, **kwargs), name = "choose")]
    fn py_choose<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.choose(py, args, kwargs)
    }

    /// Call the endpoint on exactly one actor (the mesh must have exactly one actor).
    #[pyo3(signature = (*args, **kwargs), name = "call_one")]
    fn py_call_one<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.call_one(py, args, kwargs)
    }

    /// Call the endpoint on all actors and return an iterator of Futures.
    #[pyo3(signature = (*args, **kwargs), name = "stream")]
    fn py_stream<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.stream(py, args, kwargs)
    }

    /// Send a message to all actors without waiting for responses (fire-and-forget).
    #[pyo3(signature = (*args, **kwargs), name = "broadcast")]
    fn py_broadcast<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<()> {
        self.broadcast(py, args, kwargs)
    }

    /// Send a message with optional port for response (used by actor_mesh.send).
    fn _send<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: &Bound<'py, PyDict>,
        port: Option<EitherPortRef>,
        selection: &str,
    ) -> PyResult<()> {
        let instance = self.get_caller(py)?.instance(py)?;
        let sel = to_all_or_choose(selection)?;
        let correlation_id: u64 = fastrand::u64(..);
        tracing::info!(
            target: hyperactor_telemetry::sinks::perfetto::ENDPOINT_TELEMETRY_TARGET,
            actor_id = %instance.self_addr(),
            mesh = self.mesh_name.as_str(),
            method = self.get_method_name(),
            correlation_id,
            "send"
        );
        self.send_message(
            py,
            args,
            Some(kwargs),
            port,
            sel,
            &instance,
            Some(correlation_id),
        )
    }
}

/// A Rust wrapper for Python's RemoteImpl endpoint.
///
/// This allows us to implement the adverb methods (call, choose, call_one, stream, broadcast)
/// in Rust while delegating the actual send logic to the Python RemoteImpl._send() method.
#[pyclass(
    name = "Remote",
    module = "monarch._rust_bindings.monarch_hyperactor.endpoint"
)]
pub struct Remote {
    /// The wrapped Python RemoteImpl object
    inner: Py<PyAny>,
    attrs: Arc<EndpointAttrs>,
}

impl Endpoint for Remote {
    fn get_extent(&self, py: Python<'_>) -> PyResult<Extent> {
        let extent: PyExtent = self.inner.call_method0(py, "_get_extent")?.extract(py)?;
        Ok(extent.into())
    }

    fn get_method_name(&self) -> &str {
        UNKNOWN
    }

    fn metric_attrs(&self) -> &Arc<EndpointAttrs> {
        &self.attrs
    }

    fn send_message<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
        port_ref: Option<EitherPortRef>,
        selection: AllOrChoose,
        _instance: &Instance<PythonActor>,
        correlation_id: Option<u64>,
    ) -> PyResult<()> {
        let send_kwargs = PyDict::new(py);
        match port_ref {
            Some(pr) => send_kwargs.set_item("port", pr.clone())?,
            None => send_kwargs.set_item("port", py.None())?,
        }

        send_kwargs.set_item("selection", selection.as_str())?;
        send_kwargs.set_item("correlation_id", correlation_id)?;

        let kwargs_dict = kwargs.map_or_else(|| PyDict::new(py), |d| d.clone());
        self.inner
            .call_method(py, "_send", (args.clone(), kwargs_dict), Some(&send_kwargs))?;

        Ok(())
    }

    fn get_supervision_monitor(&self) -> Option<Arc<dyn Supervisable>> {
        None // Remote endpoints don't have supervision_monitors
    }

    fn get_qualified_name(&self) -> Option<String> {
        None // Remote endpoints don't have qualified names
    }

    fn enter_endpoint_span(
        &self,
        adverb: EndpointAdverb,
        actor_id: &ActorAddr,
        correlation_id: u64,
    ) -> SpanGuard {
        let call_name = monarch_with_gil_blocking(GilSite::DisplayName, |py| {
            self.inner
                .call_method0(py, "_call_name")
                .ok()
                .and_then(|v| v.extract::<String>(py).ok())
        });
        let call_name = call_name.as_deref().unwrap_or("");
        SpanGuard::remote(adverb.as_str(), actor_id, call_name, correlation_id)
    }
}

#[pymethods]
impl Remote {
    /// Create a new Remote wrapping a Python RemoteImpl object.
    #[new]
    fn new(remote: Py<PyAny>) -> Self {
        let attrs = Arc::new(EndpointAttrs::new(UNKNOWN, None));
        Self {
            inner: remote,
            attrs,
        }
    }

    /// Send to every actor and start accumulating replies before returning.
    /// Its first observer builds the `ValueMesh`; later observers share it.
    /// Ref-free elements remain lazy. Ref-bearing batches are unpickled when
    /// built. Dropping the `Future` does not stop collection; ignored successes
    /// are not built.
    #[pyo3(signature = (*args, **kwargs), name = "call")]
    fn py_call<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.call(py, args, kwargs)
    }

    /// Sends a message to a randomly selected actor and waits for its result.
    ///
    /// Each call independently selects an actor uniformly at random. Selection does
    /// not account for actor load, so calls are balanced only across many calls. Use
    /// `call_one` on a slice of the mesh when placement must be deterministic.
    #[pyo3(signature = (*args, **kwargs), name = "choose")]
    fn py_choose<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.choose(py, args, kwargs)
    }

    /// Call the endpoint on exactly one actor (the mesh must have exactly one actor).
    #[pyo3(signature = (*args, **kwargs), name = "call_one")]
    fn py_call_one<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.call_one(py, args, kwargs)
    }

    /// Call the endpoint on all actors and return an iterator of Futures.
    #[pyo3(signature = (*args, **kwargs), name = "stream")]
    fn py_stream<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.stream(py, args, kwargs)
    }

    /// Send a message to all actors without waiting for responses (fire-and-forget).
    #[pyo3(signature = (*args, **kwargs), name = "broadcast")]
    fn py_broadcast<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<()> {
        self.broadcast(py, args, kwargs)
    }

    /// Get the rref result by calling the wrapped Remote's rref method.
    #[pyo3(signature = (*args, **kwargs))]
    fn rref<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let kwargs_dict = kwargs.map_or_else(|| PyDict::new(py), |d| d.clone());
        self.inner.call_method(py, "rref", args, Some(&kwargs_dict))
    }

    /// Get the call name by delegating to the wrapped Remote's _call_name.
    fn _call_name(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner.call_method0(py, "_call_name")
    }

    /// Get the maybe_resolvable property from the wrapped RemoteImpl.
    #[getter]
    fn _maybe_resolvable(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner.getattr(py, "_maybe_resolvable")
    }

    /// Get the resolvable property from the wrapped RemoteImpl.
    #[getter]
    fn _resolvable(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner.getattr(py, "_resolvable")
    }

    /// Get the remote_impl from the wrapped RemoteImpl.
    /// This is needed for function_to_import_path() in function.py to work correctly.
    #[getter]
    fn _remote_impl(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner.getattr(py, "_remote_impl")
    }

    /// Propagation method for tensor shape inference.
    /// Delegates to the wrapped Remote's _propagate.
    fn _propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        self.inner
            .call_method1(py, "_propagate", (args, kwargs, fake_args, fake_kwargs))
    }

    /// Propagation for fetch operations.
    /// Delegates to the wrapped Remote's _fetch_propagate.
    fn _fetch_propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        self.inner.call_method1(
            py,
            "_fetch_propagate",
            (args, kwargs, fake_args, fake_kwargs),
        )
    }

    /// Propagation for pipe operations.
    /// Delegates to the wrapped Remote's _pipe_propagate.
    fn _pipe_propagate<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyAny>,
        kwargs: &Bound<'py, PyAny>,
        fake_args: &Bound<'py, PyAny>,
        fake_kwargs: &Bound<'py, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        self.inner.call_method1(
            py,
            "_pipe_propagate",
            (args, kwargs, fake_args, fake_kwargs),
        )
    }

    /// Send a message with optional port for response.
    /// Delegates to the wrapped RemoteImpl's _send.
    fn _send<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: &Bound<'py, PyDict>,
        port: Option<Py<PyAny>>,
        selection: &str,
    ) -> PyResult<()> {
        self.inner.call_method(
            py,
            "_send",
            (args, kwargs),
            Some(&{
                let d = PyDict::new(py);
                d.set_item("port", port.unwrap_or_else(|| py.None()))?;
                d.set_item("selection", selection)?;
                d
            }),
        )?;
        Ok(())
    }

    /// Make RemoteEndpoint callable - delegates to rref() like Remote.__call__.
    #[pyo3(signature = (*args, **kwargs))]
    fn __call__<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'py, PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        self.rref(py, args, kwargs)
    }
}

pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyValueStream>()?;
    module.add_class::<ActorEndpoint>()?;
    module.add_class::<Remote>()?;

    Ok(())
}

#[derive(Named)]
struct PythonResponseMessageReducer;

impl CommReducer for PythonResponseMessageReducer {
    type Update = PythonMessage;

    fn reduce(&self, left: Self::Update, right: Self::Update) -> anyhow::Result<Self::Update> {
        Ok(ValueOverlay::try_from_runs(rle::merge_value_runs(
            left.into_overlay()?.into_runs(),
            right.into_overlay()?.into_runs(),
        ))?
        .into())
    }
}

inventory::submit! {
    ReducerFactory {
        typehash_f: <PythonResponseMessageReducer as Named>::typehash,
        builder_f: |_| Ok(Box::new(PythonResponseMessageReducer)),
    }
}

struct PythonResponseMessageAccumulator;

impl Accumulator for PythonResponseMessageAccumulator {
    type State = PythonMessage;
    type Update = PythonMessage;

    fn accumulate(&self, state: &mut Self::State, update: Self::Update) -> anyhow::Result<()> {
        *state = ValueOverlay::try_from_runs(rle::merge_value_runs(
            std::mem::take(state).into_overlay()?.into_runs(),
            update.into_overlay()?.into_runs(),
        ))?
        .into();

        Ok(())
    }

    fn reducer_spec(&self) -> Option<ReducerSpec> {
        Some(ReducerSpec {
            typehash: <PythonResponseMessageReducer as Named>::typehash(),
            builder_params: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use bytes::Bytes;
    use hyperactor::ActorAddr;
    use hyperactor::Endpoint as _;
    use hyperactor::Proc;
    use hyperactor::mailbox::MessageEnvelope;
    use hyperactor::mailbox::PortSender as _;
    use hyperactor::mailbox::Undeliverable;
    use hyperactor::mailbox::headers::OPERATION_ADVERB;
    use hyperactor::mailbox::headers::OPERATION_ENDPOINT;
    use pyo3::PyTypeInfo;
    use pyo3::exceptions::PyValueError;

    use super::*;
    use crate::traceback::ENABLE_UNAWAITED_PYTHON_TASK_TRACEBACK;

    /// Minimal `Endpoint` impl that only serves `get_qualified_name`.
    /// The default `build_operation_context_headers` consults no other
    /// method, so the rest are unreachable.
    struct TestEndpoint {
        qualified_name: Option<String>,
    }

    impl Endpoint for TestEndpoint {
        fn get_extent(&self, _py: Python<'_>) -> PyResult<Extent> {
            unreachable!()
        }
        fn get_method_name(&self) -> &str {
            unreachable!()
        }
        fn metric_attrs(&self) -> &Arc<EndpointAttrs> {
            unreachable!()
        }
        fn send_message<'py>(
            &self,
            _py: Python<'py>,
            _args: &Bound<'py, PyTuple>,
            _kwargs: Option<&Bound<'py, PyDict>>,
            _port_ref: Option<EitherPortRef>,
            _selection: AllOrChoose,
            _instance: &Instance<PythonActor>,
            _correlation_id: Option<u64>,
        ) -> PyResult<()> {
            unreachable!()
        }
        fn get_supervision_monitor(&self) -> Option<Arc<dyn Supervisable>> {
            None
        }
        fn get_qualified_name(&self) -> Option<String> {
            self.qualified_name.clone()
        }
        fn enter_endpoint_span(
            &self,
            _adverb: EndpointAdverb,
            _actor_id: &ActorAddr,
            _correlation_id: u64,
        ) -> SpanGuard {
            unreachable!()
        }
    }

    /// OC-1 request-side producer: each `EndpointAdverb` maps to the
    /// expected wire adverb string, and the qualified endpoint name
    /// from `get_qualified_name()` flows through to `OPERATION_ENDPOINT`.
    #[test]
    fn test_rc1_build_operation_context_headers_stamps_each_adverb() {
        let ep = TestEndpoint {
            qualified_name: Some("training.Philosopher.ping()".to_string()),
        };
        for (adverb, expected_adverb) in [
            (EndpointAdverb::Call, "call"),
            (EndpointAdverb::CallOne, "call_one"),
            (EndpointAdverb::Choose, "choose"),
            (EndpointAdverb::Stream, "stream"),
        ] {
            let headers = ep.build_operation_context_headers(adverb);
            assert_eq!(
                headers.get(OPERATION_ENDPOINT).as_deref(),
                Some("training.Philosopher.ping()"),
                "adverb {:?}: OPERATION_ENDPOINT",
                adverb,
            );
            assert_eq!(
                headers.get(OPERATION_ADVERB).as_deref(),
                Some(expected_adverb),
                "adverb {:?}: OPERATION_ADVERB",
                adverb,
            );
        }
    }

    /// OC-1 request-side producer: when the endpoint has no
    /// qualified name (e.g. `Remote::get_qualified_name` returns
    /// `None`), `OPERATION_ENDPOINT` is omitted while `OPERATION_ADVERB`
    /// is still stamped.
    #[test]
    fn test_rc1_build_operation_context_headers_omits_endpoint_when_no_qualified_name() {
        let ep = TestEndpoint {
            qualified_name: None,
        };
        let headers = ep.build_operation_context_headers(EndpointAdverb::CallOne);
        assert!(
            headers.get(OPERATION_ENDPOINT).is_none(),
            "OPERATION_ENDPOINT must be absent when endpoint has no qualified name",
        );
        assert_eq!(
            headers.get(OPERATION_ADVERB).as_deref(),
            Some("call_one"),
            "OPERATION_ADVERB should still be stamped",
        );
    }

    const WAIT: Duration = Duration::from_secs(30);

    fn test_instance(name: &str) -> Instance<PythonActor> {
        Proc::isolated()
            .actor_instance::<PythonActor>(name)
            .expect("the test actor instance should be created")
            .instance
    }

    fn result_message(rank: Option<usize>) -> PythonMessage {
        PythonMessage {
            kind: PythonMessageKind::Result { rank },
            ..Default::default()
        }
    }

    /// A later actor failure must be counted even when an earlier reply cannot
    /// be unpickled. A local unpickling failure alone must not mark the guard.
    #[tokio::test]
    #[ignore = "unpickling needs Monarch's Python package, which this unittest does not load"]
    async fn call_batch_marks_remote_error_before_earlier_unpickle_failure() -> PyResult<()> {
        Python::initialize();
        let instance = test_instance("batch_error_metrics");
        monarch_with_gil_blocking(GilSite::Test, |py| {
            let proc_addr = instance.self_addr().proc_addr();
            let agent = hyperactor::ActorRef::attest(
                proc_addr.actor_addr(hyperactor_mesh::proc_agent::PROC_AGENT_ACTOR_NAME),
            );
            let mesh = hyperactor_mesh::proc_mesh::ProcMeshRef::new_singleton(
                hyperactor_mesh::mesh_id::ProcMeshId::singleton(
                    Label::new("batch_error_metrics").expect("valid test label"),
                ),
                hyperactor_mesh::proc_mesh::ProcRef::new(proc_addr, 0, agent),
            )
            .expect("valid singleton reference");
            let exception = PyValueError::new_err("later remote error").into_value(py);
            let pickle = py.import("pickle")?;
            let bytes = pickle.call_method1("dumps", (exception,))?;
            let exception_part = Part::from(Bytes::from(bytes.extract::<Vec<u8>>()?));

            for (remote_exception, exception_only_refs) in
                [(false, false), (true, false), (true, true)]
            {
                let guard = RecordEndpointGuard::new(
                    tokio::time::Instant::now(),
                    Arc::new(EndpointAttrs::new("batch_error_metrics", None)),
                    EndpointAdverb::Call,
                );
                let second = if remote_exception {
                    PythonResponseMessage::Exception {
                        part: exception_part.clone(),
                        // Real actor exceptions have no reply reference table.
                        // Craft one to check the batch-wide refs predicate.
                        refs: if exception_only_refs {
                            vec![MeshRef::Proc(Box::new(mesh.clone()))]
                        } else {
                            Vec::new()
                        },
                    }
                } else {
                    PythonResponseMessage::Result {
                        part: Part::from(Bytes::from_static(b"N.")),
                        refs: Vec::new(),
                    }
                };
                let reply = EndpointReplyBatch {
                    extent: ndslice::extent!(rank = 2),
                    overlay: ValueOverlay::try_from_runs(vec![
                        (
                            0..1,
                            PythonResponseMessage::Result {
                                // Protocol 255 cannot unpickle. References on
                                // either run must force decoding this one.
                                part: Part::from(Bytes::from_static(b"\x80\xff")),
                                refs: if exception_only_refs {
                                    Vec::new()
                                } else {
                                    vec![MeshRef::Proc(Box::new(mesh.clone()))]
                                },
                            },
                        ),
                        (1..2, second),
                    ])
                    .expect("two consecutive ranks form a valid overlay"),
                    caller: CallerContext::for_instance(py, instance.clone_for_py())?,
                };
                let error = build_reply_mesh(py, &reply, Some(&guard))
                    .expect_err("the earlier reply must fail to unpickle");
                assert!(
                    error.is_instance_of::<PyValueError>(py)
                        && error
                            .to_string()
                            .contains("unsupported pickle protocol: 255"),
                    "the earlier local failure must win, not the later remote error: {error}",
                );
                assert_eq!(
                    guard.error_occurred.get(),
                    remote_exception,
                    "only a remote-exception reply should mark the error guard",
                );
            }
            Ok(())
        })
    }

    fn unexpected_message(name: &str) -> (PythonMessage, String) {
        let kind = PythonMessageKind::CallMethod {
            name: MethodSpecifier::ReturnsResponse {
                name: name.to_string(),
            },
            response_port: None,
            correlation_id: None,
        };
        let error = format!("unexpected message kind {kind:?}");
        (
            PythonMessage {
                kind,
                ..Default::default()
            },
            error,
        )
    }

    #[pyclass]
    struct IdentityFuture;

    #[pymethods]
    impl IdentityFuture {
        #[staticmethod]
        fn _from_handle(handle: Py<PyHandle>) -> Py<PyHandle> {
            handle
        }
    }

    // The endpoint adverbs resolve `Future._from_handle` through its Python
    // module. The Rust unit-test target does not package that module, so expose
    // only the identity wrapper needed to exercise the real adverbs.
    fn install_future_test_module(py: Python<'_>) -> PyResult<()> {
        let modules = py
            .import("sys")?
            .getattr("modules")?
            .cast_into::<PyDict>()
            .map_err(PyErr::from)?;
        let mut path = String::new();
        let mut parent: Option<Bound<'_, PyModule>> = None;
        for part in "monarch._src.actor.future".split('.') {
            if !path.is_empty() {
                path.push('.');
            }
            path.push_str(part);
            let module = match modules.get_item(&path)? {
                Some(module) => module.cast_into::<PyModule>().map_err(PyErr::from)?,
                None => {
                    let module = PyModule::new(py, &path)?;
                    modules.set_item(&path, &module)?;
                    module
                }
            };
            if let Some(parent) = &parent
                && parent.getattr(part).is_err()
            {
                parent.setattr(part, &module)?;
            }
            parent = Some(module);
        }
        let module = parent.expect("the dotted module path is not empty");
        if module.getattr("Future").is_err() {
            module.setattr("Future", py.get_type::<IdentityFuture>())?;
        }
        Ok(())
    }

    /// Observe one item to completion before observing another. The
    /// observation starts its collector (HDL-24).
    async fn drive_item(item: &Py<PyHandle>) -> PyResult<Py<PyAny>> {
        let wait = monarch_with_gil_blocking(GilSite::Test, |py| item.borrow(py).wait_future());
        tokio::time::timeout(WAIT, wait)
            .await
            .expect("timed out driving the reply collector")
    }

    fn assert_message_error(error: PyErr, expected: &str) {
        monarch_with_gil_blocking(GilSite::Test, |py| {
            assert!(error.get_type(py).is(PyValueError::type_object(py)));
            assert_eq!(error.value(py).to_string(), expected);
        });
    }

    async fn assert_reply_message_error(item: Py<PyHandle>, expected: &str) {
        let error = match drive_item(&item).await {
            Ok(_) => panic!("the unexpected message kind should be rejected"),
            Err(error) => error,
        };
        assert_message_error(error, expected);
    }

    fn value_stream(
        instance: &Instance<PythonActor>,
        receiver: PortReceiver<PythonMessage>,
        remaining: usize,
    ) -> PyValueStream {
        let (future_class, caller) = monarch_with_gil_blocking(GilSite::Test, |py| {
            let caller = CallerContext::for_instance(py, instance.clone_for_py())
                .expect("a test context should build from the instance");
            (py.get_type::<IdentityFuture>().into_any().unbind(), caller)
        });
        PyValueStream {
            receiver: Arc::new(tokio::sync::Mutex::new(receiver)),
            supervision_monitor: None,
            instance: instance.clone_for_py(),
            caller,
            remaining: AtomicUsize::new(remaining),
            attrs: Arc::new(EndpointAttrs::new("ownership_test", None)),
            qualified_endpoint_name: None,
            start: tokio::time::Instant::now(),
            future_class,
        }
    }

    /// Construct an item through the real iterator without starting its collector.
    fn next_reply(stream: &PyValueStream) -> Option<Py<PyHandle>> {
        monarch_with_gil_blocking(GilSite::Test, |py| -> PyResult<Option<Py<PyHandle>>> {
            stream
                .__next__(py)?
                .map(|item| item.extract(py).map_err(Into::<PyErr>::into))
                .transpose()
        })
        .expect("ValueStream.__next__ should construct its item")
    }

    #[tokio::test]
    async fn value_stream_observers_receive_in_observation_order() {
        pyo3::Python::initialize();
        let instance = test_instance("value_stream_observers_receive_in_observation_order");
        let (handle, receiver) = instance.mailbox_for_py().open_port::<PythonMessage>();
        let (first_reply, first_error) = unexpected_message("first reply");
        let (second_reply, second_error) = unexpected_message("second reply");
        handle
            .try_post(&instance, first_reply)
            .expect("the first reply should be queued");
        handle
            .try_post(&instance, second_reply)
            .expect("the second reply should be queued");
        let stream = value_stream(&instance, receiver, 2);

        let first = next_reply(&stream).expect("the first slot should yield an item");
        let second = next_reply(&stream).expect("the second slot should yield an item");

        assert_reply_message_error(second, &first_error).await;
        assert_reply_message_error(first, &second_error).await;
        assert!(
            next_reply(&stream).is_none(),
            "the two constructed observers should exhaust the stream"
        );
    }

    #[tokio::test]
    async fn dropped_value_stream_observer_leaves_reply_but_burns_slot_stranding_tail() {
        pyo3::Python::initialize();
        let instance = test_instance("dropped_value_stream_observer_leaves_reply_but_burns_slot");
        let (handle, receiver) = instance.mailbox_for_py().open_port::<PythonMessage>();
        let (first_reply, first_error) = unexpected_message("first reply");
        let (second_reply, _) = unexpected_message("second reply");
        let second_kind = second_reply.kind.clone();
        handle
            .try_post(&instance, first_reply)
            .expect("the first reply should be queued");
        handle
            .try_post(&instance, second_reply)
            .expect("the second reply should be queued");
        let stream = value_stream(&instance, receiver, 2);

        let discarded = next_reply(&stream).expect("the first slot should yield an item");
        monarch_with_gil_blocking(GilSite::Test, |_py| drop(discarded));

        let retained = next_reply(&stream).expect("the second slot should yield an item");
        assert_reply_message_error(retained, &first_error).await;
        assert!(
            next_reply(&stream).is_none(),
            "discarding an observer should still consume its iteration slot"
        );

        let stranded = stream
            .receiver
            .lock()
            .await
            .try_recv()
            .expect("the shared receiver should remain usable")
            .expect("the final reply should remain queued but unreachable by iteration");
        assert_eq!(stranded.kind, second_kind);
    }

    // A stream item observed twice shares one result: the second
    // observation neither takes another reply nor fails differently.
    #[tokio::test]
    async fn stream_item_observed_twice_shares_its_reply() {
        pyo3::Python::initialize();
        let instance = test_instance("stream_item_observed_twice_shares_its_reply");
        let (handle, receiver) = instance.mailbox_for_py().open_port::<PythonMessage>();
        let (first_reply, first_error) = unexpected_message("first reply");
        let (second_reply, _) = unexpected_message("second reply");
        let second_kind = second_reply.kind.clone();
        handle
            .try_post(&instance, first_reply)
            .expect("the first reply should be queued");
        handle
            .try_post(&instance, second_reply)
            .expect("the second reply should be queued");
        let stream = value_stream(&instance, receiver, 2);

        let item = next_reply(&stream).expect("the first slot should yield an item");
        let first = drive_item(&item)
            .await
            .expect_err("the unexpected message kind should be rejected");
        let second = drive_item(&item)
            .await
            .expect_err("a second observation should read the same error");
        monarch_with_gil_blocking(GilSite::Test, |py| {
            assert!(
                first.value(py).is(second.value(py)),
                "both observations should raise the same exception object"
            );
        });
        assert_message_error(first, &first_error);

        let queued = stream
            .receiver
            .lock()
            .await
            .try_recv()
            .expect("the shared receiver should remain usable")
            .expect("the second reply should remain queued");
        assert_eq!(queued.kind, second_kind);
    }

    struct RecordingCallEndpoint {
        instance: Instance<PythonActor>,
        attrs: Arc<EndpointAttrs>,
        submissions: AtomicUsize,
        response_ports: Mutex<Vec<EitherPortRef>>,
    }

    impl RecordingCallEndpoint {
        fn new(instance: Instance<PythonActor>) -> Self {
            Self {
                instance,
                attrs: Arc::new(EndpointAttrs::new("ownership_test", None)),
                submissions: AtomicUsize::new(0),
                response_ports: Mutex::new(Vec::new()),
            }
        }

        fn take_recorded_port(&self) -> EitherPortRef {
            self.response_ports
                .lock()
                .expect("the response-port recorder should not be poisoned")
                .pop()
                .expect("call should have supplied a response port")
        }
    }

    impl Endpoint for RecordingCallEndpoint {
        fn get_extent(&self, _py: Python<'_>) -> PyResult<Extent> {
            Ok(Extent::unity())
        }

        fn get_method_name(&self) -> &str {
            "ownership_test"
        }

        fn metric_attrs(&self) -> &Arc<EndpointAttrs> {
            &self.attrs
        }

        fn send_message<'py>(
            &self,
            _py: Python<'py>,
            _args: &Bound<'py, PyTuple>,
            _kwargs: Option<&Bound<'py, PyDict>>,
            port_ref: Option<EitherPortRef>,
            _selection: AllOrChoose,
            _instance: &Instance<PythonActor>,
            _correlation_id: Option<u64>,
        ) -> PyResult<()> {
            let port = port_ref.expect("call and call_one should supply a response port");
            self.response_ports
                .lock()
                .expect("the response-port recorder should not be poisoned")
                .push(port);
            self.submissions.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn get_supervision_monitor(&self) -> Option<Arc<dyn Supervisable>> {
            None
        }

        fn get_qualified_name(&self) -> Option<String> {
            Some("ownership_test.call()".to_string())
        }

        fn enter_endpoint_span(
            &self,
            adverb: EndpointAdverb,
            actor_id: &ActorAddr,
            correlation_id: u64,
        ) -> SpanGuard {
            SpanGuard::actor_endpoint(
                adverb.as_str(),
                actor_id,
                "ownership_test_mesh",
                "ownership_test",
                correlation_id,
            )
        }

        fn get_caller(&self, py: Python<'_>) -> PyResult<CallerContext> {
            CallerContext::for_instance(py, self.instance.clone_for_py())
        }
    }

    fn call_observer(endpoint: &RecordingCallEndpoint, adverb: EndpointAdverb) -> Py<PyHandle> {
        monarch_with_gil_blocking(GilSite::Test, |py| -> PyResult<Py<PyHandle>> {
            install_future_test_module(py)?;
            let args = PyTuple::empty(py);
            let observer = match adverb {
                EndpointAdverb::Call => endpoint.call(py, &args, None)?,
                EndpointAdverb::CallOne => endpoint.call_one(py, &args, None)?,
                EndpointAdverb::Choose => endpoint.choose(py, &args, None)?,
                _ => unreachable!("this witness covers ordinary reply collectors"),
            };
            observer.extract(py).map_err(Into::<PyErr>::into)
        })
        .expect("call should return an observer")
    }

    /// Exercise the shared construction used by the native methods, without the
    /// Python wrapper. This fixture records sending rather than running an actor.
    fn native_collector(endpoint: &RecordingCallEndpoint, adverb: EndpointAdverb) -> ReplyFuture {
        monarch_with_gil_blocking(GilSite::Test, |py| -> PyResult<ReplyFuture> {
            let args = PyTuple::empty(py);
            match adverb {
                EndpointAdverb::Call => {
                    Ok(Box::pin(Endpoint::call_future(endpoint, py, &args, None)?))
                }
                EndpointAdverb::CallOne => Ok(Box::pin(Endpoint::call_one_future(
                    endpoint, py, &args, None,
                )?)),
                _ => unreachable!("this witness covers call and call_one"),
            }
        })
        .expect("native construction should send and return its collector")
    }

    /// Both collectors own their reply port before the first poll. Successful
    /// delivery is the positive control for the later dropped-port assertion.
    async fn assert_native_collector_ownership(adverb: EndpointAdverb) {
        pyo3::Python::initialize();
        let instance = test_instance(adverb.as_str());
        let endpoint = RecordingCallEndpoint::new(instance.clone_for_py());
        let retained = native_collector(&endpoint, adverb);
        assert_eq!(endpoint.submissions.load(Ordering::SeqCst), 1);
        let retained_port = endpoint.take_recorded_port();
        match retained_port {
            EitherPortRef::Once(PythonOncePortRef { inner: Some(port) }) => {
                let (return_handle, _return_receiver) = instance
                    .mailbox_for_py()
                    .open_port::<Undeliverable<MessageEnvelope>>();
                instance
                    .mailbox_for_py()
                    .serialize_and_send_once(port, result_message(Some(0)), return_handle)
                    .expect("the retained call reply should serialize");
                let collected = tokio::time::timeout(WAIT, retained)
                    .await
                    .expect("the retained call should finish")
                    .expect("the retained call should collect its reply");
                monarch_with_gil_blocking(GilSite::Test, |py| {
                    collected
                        .extract::<Py<PyValueMesh>>(py)
                        .expect("call should return a ValueMesh");
                });
            }
            EitherPortRef::Unbounded(port) => {
                // An unexpected message produces a specific error before unpickling.
                // That exact error proves this reply reached the retained collector.
                let (reply, expected_error) = unexpected_message("native call_one reply");
                port.inner.post(&instance, reply);
                let error = tokio::time::timeout(WAIT, retained)
                    .await
                    .expect("the retained call_one should finish")
                    .expect_err("the unexpected reply kind should fail collection");
                assert_message_error(error, &expected_error);
            }
            _ => panic!("the recorded response port should be populated"),
        }

        let discarded = native_collector(&endpoint, adverb);
        assert_eq!(endpoint.submissions.load(Ordering::SeqCst), 2);
        let dropped_port = endpoint.take_recorded_port();
        drop(discarded);
        let (return_handle, mut return_receiver) = instance
            .mailbox_for_py()
            .open_port::<Undeliverable<MessageEnvelope>>();
        let dropped_destination = match dropped_port {
            EitherPortRef::Once(PythonOncePortRef { inner: Some(port) }) => {
                let destination = port.port_addr().clone();
                instance
                    .mailbox_for_py()
                    .serialize_and_send_once(port, result_message(Some(0)), return_handle)
                    .expect("the discarded call reply should serialize");
                destination
            }
            EitherPortRef::Unbounded(port) => {
                let destination = port.inner.port_addr().clone();
                instance
                    .mailbox_for_py()
                    .serialize_and_send(&port.inner, result_message(None), return_handle)
                    .expect("the discarded call_one reply should serialize");
                destination
            }
            _ => panic!("the recorded response port should be populated"),
        };
        let undeliverable = tokio::time::timeout(WAIT, return_receiver.recv())
            .await
            .expect("the dropped port must report delivery failure within the deadline")
            .expect("the return port should receive the delivery failure");
        let Undeliverable::Returned(envelope) = undeliverable else {
            panic!("the failed response should retain its envelope");
        };
        assert_eq!(envelope.dest(), &dropped_destination);
        assert_eq!(endpoint.submissions.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn native_call_sends_before_poll_and_drop_closes_response_port() {
        assert_native_collector_ownership(EndpointAdverb::Call).await;
    }

    #[tokio::test]
    async fn native_call_one_sends_before_poll_and_drop_closes_response_port() {
        assert_native_collector_ownership(EndpointAdverb::CallOne).await;
    }

    /// Poll an eagerly collected reply. Polling may reconstruct successful
    /// bytes; it does not drive the reply-receive producer.
    async fn poll_reply(handle: &Py<PyHandle>) -> PyResult<Py<PyAny>> {
        tokio::time::timeout(WAIT, async {
            loop {
                match monarch_with_gil_blocking(GilSite::Test, |py| {
                    let value = handle.call_method0(py, "poll")?;
                    Ok::<_, PyErr>((!value.is_none(py)).then_some(value))
                }) {
                    Ok(Some(value)) => return Ok(value),
                    Err(error) => return Err(error),
                    Ok(None) => tokio::time::sleep(Duration::from_millis(1)).await,
                }
            }
        })
        .await
        .expect("reply collection must finish without awaiting its Handle")
    }

    /// The multipart codec shares these bytes rather than copying them. Their
    /// final drop acknowledges that the reply and its unobserved result are gone.
    /// A queued reply or an Undeliverable envelope would still own the bytes.
    struct ReplyBytes(Option<tokio::sync::oneshot::Sender<()>>);

    impl AsRef<[u8]> for ReplyBytes {
        fn as_ref(&self) -> &[u8] {
            b"\x80\x04N."
        }
    }

    impl Drop for ReplyBytes {
        fn drop(&mut self) {
            if let Some(consumed) = self.0.take() {
                let _ = consumed.send(());
            }
        }
    }

    async fn assert_python_collector_ownership(adverb: EndpointAdverb) {
        pyo3::Python::initialize();
        let instance = test_instance(adverb.as_str());
        let endpoint = RecordingCallEndpoint::new(instance.clone_for_py());

        let retained = call_observer(&endpoint, adverb);
        assert_eq!(
            endpoint.submissions.load(Ordering::SeqCst),
            1,
            "submission should happen before the adverb returns"
        );
        let retained_port = endpoint.take_recorded_port();
        let (return_handle, _return_receiver) = instance
            .mailbox_for_py()
            .open_port::<Undeliverable<MessageEnvelope>>();
        match retained_port {
            EitherPortRef::Once(PythonOncePortRef { inner: Some(port) }) => {
                instance
                    .mailbox_for_py()
                    .serialize_and_send_once(port, result_message(Some(0)), return_handle)
                    .expect("the retained call reply should serialize");
                let collected = poll_reply(&retained)
                    .await
                    .expect("call should collect its reply");
                monarch_with_gil_blocking(GilSite::Test, |py| {
                    collected
                        .extract::<Py<PyValueMesh>>(py)
                        .expect("call should return a ValueMesh");
                });
            }
            EitherPortRef::Unbounded(port) => {
                let (reply, expected_error) = unexpected_message("eager single reply");
                port.inner.post(&instance, reply);
                let error = poll_reply(&retained)
                    .await
                    .expect_err("the unexpected reply kind should fail collection");
                assert_message_error(error, &expected_error);
            }
            _ => panic!("the recorded response port should be populated"),
        }

        let discarded = call_observer(&endpoint, adverb);
        assert_eq!(
            endpoint.submissions.load(Ordering::SeqCst),
            2,
            "the second operation should also be submitted before observation"
        );
        let dropped_port = endpoint.take_recorded_port();
        monarch_with_gil_blocking(GilSite::Test, |_py| drop(discarded));

        let (consumed, mut acknowledgement) = tokio::sync::oneshot::channel();
        let payload = Part::from(Bytes::from_owner(ReplyBytes(Some(consumed))));
        let (return_handle, mut return_receiver) = instance
            .mailbox_for_py()
            .open_port::<Undeliverable<MessageEnvelope>>();
        // Keep the return port connected until we check for a bounced reply.
        // Each send consumes its own clone of the sender.
        match dropped_port {
            EitherPortRef::Once(PythonOncePortRef { inner: Some(port) }) => {
                let mut reply = result_message(Some(0));
                reply.message = payload;
                instance
                    .mailbox_for_py()
                    .serialize_and_send_once(port, reply, return_handle.clone())
                    .expect("the unobserved call reply should serialize");
            }
            EitherPortRef::Unbounded(port) => {
                let mut reply = result_message(None);
                reply.message = payload;
                instance
                    .mailbox_for_py()
                    .serialize_and_send(&port.inner, reply, return_handle.clone())
                    .expect("the unobserved single reply should serialize");
            }
            _ => panic!("the recorded response port should be populated"),
        }
        tokio::time::timeout(WAIT, async {
            loop {
                tokio::select! {
                    completion = &mut acknowledgement => break completion,
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {
                        // PyO3 may defer destruction of the discarded ValueMesh
                        // until a thread next acquires the GIL.
                        monarch_with_gil_blocking(GilSite::Test, |_py| {});
                    }
                }
            }
        })
        .await
        .expect("the collector must consume the reply after its observer is dropped")
        .expect("reply destruction should acknowledge completion");
        assert!(
            return_receiver
                .try_recv()
                .expect("the return port should remain open")
                .is_none(),
            "an unobserved reply should not bounce back to the replying actor"
        );
        drop(return_handle);
        assert_eq!(endpoint.submissions.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn call_collects_before_observation_and_survives_observer_drop() {
        assert_python_collector_ownership(EndpointAdverb::Call).await;
    }

    #[tokio::test]
    async fn call_one_collects_before_observation_and_survives_observer_drop() {
        assert_python_collector_ownership(EndpointAdverb::CallOne).await;
    }

    #[tokio::test]
    async fn choose_collects_before_observation_and_survives_observer_drop() {
        assert_python_collector_ownership(EndpointAdverb::Choose).await;
    }

    // HDL-13, HDL-27: the real Python adverbs collect successful bytes without
    // reconstructing them. Their last owner releases those bytes when ignored.
    #[tokio::test]
    async fn adverbs_retain_raw_success_until_observation() {
        pyo3::Python::initialize();
        for adverb in [
            EndpointAdverb::Call,
            EndpointAdverb::CallOne,
            EndpointAdverb::Choose,
        ] {
            let instance = test_instance(adverb.as_str());
            let endpoint = RecordingCallEndpoint::new(instance.clone_for_py());
            let observer = call_observer(&endpoint, adverb);
            let port = endpoint.take_recorded_port();
            let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
            let mut reply = result_message(Some(0));
            reply.message = Part::from(Bytes::from_owner(ReplyBytes(Some(dropped_tx))));
            match port {
                EitherPortRef::Unbounded(port) => port.inner.post(&instance, reply),
                EitherPortRef::Once(PythonOncePortRef { inner: Some(port) }) => {
                    // A non-live reference forces the ref-bearing batch path
                    // without starting another proc. The serialized `None` and
                    // reference table must stay `Raw` until observation.
                    let proc_addr = instance.self_addr().proc_addr();
                    let agent = hyperactor::ActorRef::attest(
                        proc_addr.actor_addr(hyperactor_mesh::proc_agent::PROC_AGENT_ACTOR_NAME),
                    );
                    let mesh = hyperactor_mesh::proc_mesh::ProcMeshRef::new_singleton(
                        hyperactor_mesh::mesh_id::ProcMeshId::singleton(
                            Label::new("retained_reply").expect("valid test label"),
                        ),
                        hyperactor_mesh::proc_mesh::ProcRef::new(proc_addr, 0, agent),
                    )
                    .expect("valid singleton reference");
                    reply.refs.push(MeshRef::Proc(Box::new(mesh)));
                    let (return_handle, _return_receiver) = instance
                        .mailbox_for_py()
                        .open_port::<Undeliverable<MessageEnvelope>>();
                    instance
                        .mailbox_for_py()
                        .serialize_and_send_once(port, reply, return_handle)
                        .expect("the once-port batch should serialize");
                }
                _ => panic!("the recorded response port must be populated"),
            }
            let raw = tokio::time::timeout(WAIT, async {
                loop {
                    let arrived = monarch_with_gil_blocking(GilSite::Test, |py| {
                        observer.borrow(py).received_raw_for_test()
                    });
                    if let Some(raw) = arrived {
                        break raw;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the eager reply producer must acknowledge arrival");
            assert!(
                raw,
                "successful replies must remain Raw, not unpickle on the producer"
            );
            assert!(
                matches!(
                    dropped_rx.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ),
                "the unobserved raw Handle must still own the original bytes"
            );
            monarch_with_gil_blocking(GilSite::Test, |_py| drop(observer));
            tokio::time::timeout(WAIT, dropped_rx)
                .await
                .expect("ignored bytes must be released")
                .expect("byte destruction acknowledges release");
        }
    }

    // With ENABLE_UNAWAITED_PYTHON_TASK_TRACEBACK set, each adverb keeps its
    // creation traceback, so an unobserved failure still logs where the call
    // was made. Without it, none is captured.
    #[tokio::test]
    async fn adverbs_capture_creation_traceback_only_when_enabled() {
        pyo3::Python::initialize();
        let instance = test_instance("adverbs_capture_creation_traceback_only_when_enabled");
        let endpoint = RecordingCallEndpoint::new(instance.clone_for_py());
        let config = hyperactor_config::global::lock();
        for adverb in [
            EndpointAdverb::Call,
            EndpointAdverb::CallOne,
            EndpointAdverb::Choose,
        ] {
            for enabled in [false, true] {
                let _guard = config.override_key(ENABLE_UNAWAITED_PYTHON_TASK_TRACEBACK, enabled);
                let observer = call_observer(&endpoint, adverb);
                let captured = monarch_with_gil_blocking(GilSite::Test, |py| {
                    let captured = observer.borrow(py).has_traceback_for_test();
                    drop(observer);
                    captured
                });
                assert_eq!(
                    captured,
                    enabled,
                    "{} should capture a creation traceback only when enabled",
                    adverb.as_str()
                );
            }
        }
    }

    // Construction captures the opt-in creation stack, and
    // starting the item transfers it to the Handle's unobserved-error log.
    #[tokio::test]
    async fn stream_items_capture_creation_traceback_only_when_enabled() {
        pyo3::Python::initialize();
        let instance = test_instance("stream_items_capture_creation_traceback_only_when_enabled");
        let config = hyperactor_config::global::lock();
        for enabled in [false, true] {
            let _guard = config.override_key(ENABLE_UNAWAITED_PYTHON_TASK_TRACEBACK, enabled);
            let (sender, receiver) = instance.mailbox_for_py().open_port::<PythonMessage>();
            let (message, expected) = unexpected_message("traceback reply");
            // Queue the reply before starting the collector, so it cannot be
            // left waiting when this iteration ends.
            sender
                .try_post(&instance, message)
                .expect("the reply should be queued");
            let stream = value_stream(&instance, receiver, 1);
            let item = next_reply(&stream).expect("the slot should yield an item");
            let (captured, wait) = monarch_with_gil_blocking(GilSite::Test, |py| {
                let item = item.borrow(py);
                (item.has_traceback_for_test(), item.wait_future())
            });
            assert_eq!(
                captured, enabled,
                "a stream item should capture a creation traceback only when enabled"
            );
            let error = tokio::time::timeout(WAIT, wait)
                .await
                .expect("the queued reply should complete the collector")
                .expect_err("the unexpected message kind should be rejected");
            assert_message_error(error, &expected);
        }
    }
}
