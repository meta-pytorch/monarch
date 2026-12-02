/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Python's `serve` and `connect`: a rendezvous-facilitated exchange of actor
//! mesh references.
//!
//! An actor opens a rendezvous and hands out its address. Python uses a
//! `RendezvousAddr` for calls and its text form when passing it to another
//! process. Each `serve` offers a mesh reference through the rendezvous, and
//! each `connect` asks for that reference while offering one of its own.
//! Every call names the class it expects of the other side's mesh, and
//! either the exact region it expects or `ONE_RANK`, any one-rank region.
//! The rendezvous checks both expectations, then swaps the two references.
//!
//! Both calls return a pending mesh at once, built from the region the call
//! expects, or with the scalar shape for `ONE_RANK`. Calls on it queue until
//! the pairing supplies the reference.
//!
//! A side offers a reference it holds, or itself, and what it offers always
//! crosses as a mesh reference. A mesh offers its own reference. The
//! caller's own instance is offered as a one-rank data mesh over its own
//! actor, which neither owns nor stops that actor, though its on-demand
//! monitor can still report the actor's failure. Only the caller's own
//! instance can be offered, so an instance offer always names the caller
//! (TJ-1). A mesh offer names the offered actors.
//!
//! The native rendezvous is `hyperactor_remote::rendezvous`; this module
//! gives it Python's protocol and the Python calls.
//!
//! See `monarch._src.actor.rendezvous` for a Python example showing
//! `open_rendezvous`, `serve`, and `connect`.
//!
//! ## Token-join invariants (TJ-*)
//!
//! - **TJ-1 (check before sending).** `RendezvousAddr.from_str` checks the
//!   address text and raises `ValueError` if it cannot be parsed. Passing
//!   text to `serve` or `connect` raises `TypeError` before sending. An
//!   invalid timeout or an offered instance that isn't the caller's own
//!   raises `ValueError` before sending. An offer that is neither a mesh nor an
//!   instance raises `TypeError`, also before sending. An expected class is
//!   checked before sending too: Python calls `_MeshInterface.of` on it
//!   before the binding (SA-5 in `actor_mesh.py`), which raises `TypeError`
//!   for a non-class and `ValueError` for a class that fails the checks.
//!   Regions are checked where they are made, through
//!   `Region::try_from_parts` (ndslice's NDR-1): `Region(labels, slice)`,
//!   `Region.from_str` and unpickling a `Region` raise `ValueError` for bad
//!   parts, and a request whose region fails to decode is rejected before
//!   `check`, keeping the offer.
//!   `Shape.region` on a `Shape` decoded from crafted bytes is not checked.
//! - **TJ-2 (region checked twice).** Each side's region expectation is a
//!   predicate over the other side's offered region: a concrete region means
//!   exactly that region, and `ONE_RANK` means any region with one rank. It
//!   is checked at the rendezvous before commit, and again by the receiver
//!   against the reference it receives, before queued calls are released. A
//!   `ONE_RANK` expectation receives one actor: the offered member, as a
//!   one-rank data mesh over the scalar region.
//! - **TJ-3 (failures stay local).** A failed or abandoned pairing fails the
//!   pending mesh's `initialized` and reply-bearing calls, never the calling
//!   actor. A failed check reaches only the connector; the server's offer
//!   stays for a matching one.
//! - **TJ-4 (opener owns its rendezvous).** Opening neither changes mesh
//!   ownership nor permits the rendezvous to outlive the actor that opened it.
//! - **TJ-5 (serve through the opener).** `serve` names an address opened by
//!   the calling actor in this process. Any other address raises `ValueError`.
//! - **TJ-6 (class checked twice).** Each side's expected class must be in the
//!   other side's offered ancestry: every class in the offered class's
//!   `__mro__`, as `module.qualname`. So a base class matches, and `Actor`
//!   matches any actor. The rendezvous checks it before commit, in both
//!   directions, and a failure behaves as a region mismatch does (TJ-3). Like
//!   the region (TJ-2), it is checked again by the receiver, against the class
//!   names that arrive with the reference, before queued calls are released.
//!   Both sides must import a class under the same name, and the check catches
//!   programs that disagree, not a peer that misreports its ancestry.
//! - **TJ-7 (a refused offer raises).** A `serve` whose offer the rendezvous
//!   refuses raises `RuntimeError` at the call and returns no mesh. A
//!   rendezvous refuses offers once stopping has closed it to new messages
//!   (`hyperactor_remote`'s RDV-10), which has usually happened before its
//!   opener's `__cleanup__` runs. An offer accepted just before that can go
//!   unanswered if the rendezvous stops before handling it: stopping fails
//!   only the offers in its queue (RDV-7).

mod exchange;

use hyperactor_remote::rendezvous::RendezvousAddr;
use monarch_types::MapPyErr;
use pyo3::prelude::*;
use pyo3::types::PyType;

use self::exchange::ConnectArgs;
use self::exchange::Offered;
use self::exchange::Opened;
use self::exchange::RegionPredicate;
use self::exchange::ServeArgs;
pub(crate) use self::exchange::with_owner_accepting_children;
use crate::actor_mesh::PythonActorMesh;
use crate::context::PyInstance;
use crate::shape::PyRegion;

/// A parsed rendezvous address, `id@location`: a supported transport, a
/// location you can dial, and no `?join=` suffix. Parsing checks the
/// address's form, not that a rendezvous is running there; `connect` finds
/// that out.
#[pyclass(
    name = "RendezvousAddr",
    module = "monarch._rust_bindings.monarch_hyperactor.rendezvous",
    frozen
)]
struct PyRendezvousAddr {
    inner: RendezvousAddr,
}

#[pymethods]
impl PyRendezvousAddr {
    /// Parse address text with the native rendezvous parser (TJ-1, RDV-9).
    #[staticmethod]
    fn from_str(text: &str) -> PyResult<Self> {
        let inner = text.parse::<RendezvousAddr>().map_pyerr()?;
        Ok(Self { inner })
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    /// Restore the address through the same parser after crossing an endpoint.
    fn __reduce__<'py>(&self, py: Python<'py>) -> PyResult<(Bound<'py, PyAny>, (String,))> {
        let from_str = py.get_type::<Self>().getattr("from_str")?;
        Ok((from_str, (self.inner.to_string(),)))
    }
}

/// Expect one actor over any one-rank region. Python's `ONE_RANK` is the one
/// instance a program needs.
#[pyclass(
    name = "OneRank",
    module = "monarch._rust_bindings.monarch_hyperactor.rendezvous",
    frozen
)]
struct PyOneRank;

#[pymethods]
impl PyOneRank {
    #[new]
    fn new() -> Self {
        Self
    }

    fn __repr__(&self) -> &'static str {
        "ONE_RANK"
    }

    fn __reduce__<'py>(&self, py: Python<'py>) -> PyResult<(Bound<'py, PyAny>, ())> {
        Ok((py.get_type::<Self>().into_any(), ()))
    }
}

/// What a call expects of the other side's region: a concrete region, or
/// `ONE_RANK`.
#[derive(FromPyObject)]
enum Expects<'py> {
    Region(PyRegion),
    OneRank(
        #[expect(
            dead_code,
            reason = "only the argument's type matters; ONE_RANK carries no data"
        )]
        PyRef<'py, PyOneRank>,
    ),
}

impl From<Expects<'_>> for RegionPredicate {
    fn from(expects: Expects<'_>) -> Self {
        match expects {
            Expects::Region(region) => Self::Equals(region.inner),
            Expects::OneRank(_) => Self::OneRank,
        }
    }
}

/// Open a rendezvous owned by the calling actor and return its address.
///
/// Called by Python's `open_rendezvous()`. `instance` is the calling actor,
/// or the process's root client outside an actor. Stopping that actor stops
/// the rendezvous. A stopping or ended actor raises `RuntimeError` (TJ-4).
#[pyfunction]
fn open_rendezvous(instance: &PyInstance) -> PyResult<PyRendezvousAddr> {
    let inner = Opened::from_python(instance)?.register();
    Ok(PyRendezvousAddr { inner })
}

/// Post one offer at `address` and return the connector's mesh, pending.
///
/// Called by Python's `serve()`. The returned mesh has region `expects`, or
/// the scalar region for `ONE_RANK`, and its calls queue until a connector
/// pairs. A connector whose mesh's region doesn't satisfy `expects`, or
/// whose class's ancestry lacks `expects_class`, is refused, and the offer
/// stays (TJ-2, TJ-3, TJ-6). A rendezvous that refuses the offer raises
/// `RuntimeError` here (TJ-7).
#[pyfunction]
fn serve(
    instance: &PyInstance,
    address: &PyRendezvousAddr,
    offered: Offered<'_>,
    expects: Expects<'_>,
    expects_class: &Bound<'_, PyType>,
) -> PyResult<PythonActorMesh> {
    // TJ-1/TJ-5: every check precedes posting the offer.
    ServeArgs::from_python(
        instance,
        &address.inner,
        offered,
        expects.into(),
        expects_class,
    )?
    .post(instance)
}

/// Ask for the mesh offered at `address`, offering `offered` in return, and
/// return it, pending.
///
/// Called by Python's `connect()`. Raise `ValueError` for an invalid timeout
/// or offer before sending (TJ-1). The returned mesh has region
/// `expects`, or the scalar region for `ONE_RANK`; a rejection, an expiry,
/// or a region or class mismatch fails it, not the caller (TJ-2, TJ-3,
/// TJ-6). The timeout bounds the pairing, not endpoint calls.
#[pyfunction]
fn connect(
    instance: &PyInstance,
    address: &PyRendezvousAddr,
    offered: Offered<'_>,
    expects: Expects<'_>,
    expects_class: &Bound<'_, PyType>,
    timeout_secs: f64,
) -> PyResult<PythonActorMesh> {
    // TJ-1: every check precedes sending.
    ConnectArgs::from_python(
        instance,
        &address.inner,
        offered,
        expects.into(),
        expects_class,
        timeout_secs,
    )?
    .start(instance)
}

pub fn register_python_bindings(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyRendezvousAddr>()?;
    module.add_class::<PyOneRank>()?;
    for function in [
        wrap_pyfunction!(open_rendezvous, module)?,
        wrap_pyfunction!(serve, module)?,
        wrap_pyfunction!(connect, module)?,
    ] {
        function.setattr(
            "__module__",
            "monarch._rust_bindings.monarch_hyperactor.rendezvous",
        )?;
        module.add_function(function)?;
    }
    Ok(())
}
