/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The exchange behind `serve` and `connect`: the protocol, the rendezvous
//! this process opened, and each call's prepared arguments. The TJ-*
//! invariants are registered in the parent module.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use hyperactor::Actor;
use hyperactor::ActorAddr;
use hyperactor::ActorRef;
use hyperactor::Instance;
use hyperactor::id::Label;
use hyperactor_config::global;
use hyperactor_mesh::actor_mesh::ActorMeshRef;
use hyperactor_mesh::mesh_id::ActorMeshId;
use hyperactor_remote::config::RENDEZVOUS_MAX_WAIT;
use hyperactor_remote::rendezvous;
use hyperactor_remote::rendezvous::ConnectError;
use hyperactor_remote::rendezvous::PairingRejection;
use hyperactor_remote::rendezvous::RendezvousAddr;
use hyperactor_remote::rendezvous::RendezvousProtocol;
use hyperactor_remote::rendezvous::Served;
use hyperactor_remote::rendezvous::Server;
use ndslice::Region;
use ndslice::view::Ranked;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyTimeoutError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyType;
use serde::Deserialize;
use serde::Serialize;
use typeuri::Named;

use crate::actor::PythonActor;
use crate::actor_mesh::PythonActorMesh;
use crate::actor_mesh::PythonActorMeshImpl;
use crate::actor_mesh::SupervisableActorMesh;
use crate::context::PyInstance;
use crate::runtime::get_tokio_runtime;
use crate::shape::PyRegion;
/// What a caller brings to the rendezvous.
/// Both `serve` and `connect` build one of these.
#[derive(Clone, Debug, Serialize, Deserialize, Named)]
pub struct ExchangeSide {
    /// The mesh this caller offers to the other side.
    offered: ActorMeshRef<PythonActor>,
    /// The offered mesh's class and its bases, in `__mro__` order, each as
    /// `module.qualname`.
    offered_classes: Vec<String>,
    /// What this caller asks the rendezvous to check of the peer's mesh's
    /// region.
    expects: RegionPredicate,
    /// The class this caller asks for, as `module.qualname`. Any offered mesh
    /// whose class's ancestry includes it matches.
    expects_class: String,
}
wirevalue::register_type!(ExchangeSide);

/// The [`RendezvousProtocol`] used by Python `serve` and `connect`.
///
/// Each caller gives the rendezvous an [`ExchangeSide`] with a mesh
/// reference, its class's ancestry, and the region and class it expects of
/// the other side. The rendezvous checks both sides' expectations before
/// swapping the references.
#[derive(Named)]
pub struct PythonMeshExchange;

/// A predicate over the region the other side offers (TJ-2).
///
/// A predicate a connector sends is checked inside the server's process,
/// at the rendezvous, before any pairing. So it is data from this closed
/// vocabulary, not code: running a peer's function there would let anyone
/// who can reach the address run code in the server.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Named)]
pub(super) enum RegionPredicate {
    /// The offered region equals this one.
    Equals(Region),
    /// The offered region has exactly one rank, whatever its shape.
    OneRank,
}
wirevalue::register_type!(RegionPredicate);

impl RegionPredicate {
    /// Whether `offered` satisfies this predicate. The rendezvous's check
    /// and the receiver's re-check both call this (TJ-2).
    fn holds(&self, offered: &Region) -> bool {
        match self {
            Self::Equals(expected) => offered == expected,
            Self::OneRank => offered.num_ranks() == 1,
        }
    }
}

impl std::fmt::Display for RegionPredicate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Equals(region) => write!(f, "region '{region}'"),
            Self::OneRank => f.write_str("any one-rank region"),
        }
    }
}

/// The canonical scalar region: no dimensions and offset 0, the value
/// Python's `Extent([], []).region` builds. A one-actor reference has it.
fn canonical_scalar() -> Region {
    ndslice::extent!().into()
}

impl RendezvousProtocol for PythonMeshExchange {
    /// The server's offer, posted by `serve`.
    type Provides = ExchangeSide;
    /// The connector's value, sent with the `connect` request.
    type InExchangeFor = ExchangeSide;

    /// Each mesh must have the region and class the other caller asked for
    /// (TJ-2, TJ-6). If either check fails, the connector gets an error and
    /// the server's offer stays available (TJ-3).
    fn check(server: &ExchangeSide, connector: &ExchangeSide) -> Result<(), PairingRejection> {
        // TJ-1: decoding the request already checked its regions.
        // TJ-2, TJ-6: Does the server's mesh have the region and class the
        // connector asked for?
        if !server.satisfies(&connector.expects, &connector.expects_class) {
            return Err(PairingRejection::new(format!(
                "the connector expects {} over {}, but the server offers {} over region '{}'",
                connector.expects_class,
                connector.expects,
                server.offered_class(),
                server.offered.region()
            )));
        }
        // Does the connector's mesh have the region and class the server
        // asked for?
        if !connector.satisfies(&server.expects, &server.expects_class) {
            return Err(PairingRejection::new(format!(
                "the server expects {} over {}, but the connector offers {} over region '{}'",
                server.expects_class,
                server.expects,
                connector.offered_class(),
                connector.offered.region()
            )));
        }
        Ok(())
    }
}

/// Create a child of `owner` with `create`, but only while `owner` accepts
/// children. `owner` is the actor that will own the rendezvous, not
/// necessarily an actor in the mesh it offers.
///
/// Reject publication if the owner is stopping or has ended. Otherwise,
/// hold its status read lock until the new child is linked to it. This
/// prevents the owner from stopping between the check and child creation,
/// which could leave the token running after its owner has stopped.
///
/// `before_create` lets tests request a stop inside that protected interval.
/// Production callers pass a no-op.
pub(crate) fn with_owner_accepting_children<A, T>(
    owner: &Instance<A>,
    before_create: impl FnOnce(),
    create: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T>
where
    A: Actor,
{
    let status_receiver = owner.status();
    // Read the current status and hold its read lock until this function returns.
    let status_guard = status_receiver.borrow();
    // TJ-4 (PYTK-4): hold this status guard until the rendezvous is linked as a child.
    // A stopping owner gets no new rendezvous. Hyperactor still lets cleanup
    // spawn children, so this is the rendezvous's rule, not the status's.
    anyhow::ensure!(
        !status_guard.is_stopping() && !status_guard.is_terminal(),
        "the token owner {} is {}",
        owner.self_addr(),
        *status_guard
    );
    // Tests can request a competing stop here, while we still hold the lock.
    before_create();
    create()
}

/// A rendezvous opened in this process, and the actor that opened it.
pub(super) struct Opened {
    /// The actor that opened the rendezvous; only it may serve (TJ-5).
    owner: ActorAddr,
    /// The handle `serve` posts offers through.
    server: Server<PythonMeshExchange>,
}

impl Opened {
    /// Open a rendezvous owned by the calling Python actor, or by the
    /// process's root client outside an actor. A stopping or ended actor
    /// raises `RuntimeError` (TJ-4).
    pub(super) fn from_python(instance: &PyInstance) -> PyResult<Self> {
        // Spawning the rendezvous schedules work on Monarch's Tokio runtime.
        let _runtime = get_tokio_runtime().enter();
        let owner: &Instance<PythonActor> = instance;
        Self::open(owner, || {}).map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    /// Record this rendezvous in [`OPENED`], so its opener can serve through
    /// it (TJ-5), and return its address for Python.
    pub(super) fn register(self) -> RendezvousAddr {
        let address = self.server.address().clone();
        OPENED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(address.clone(), Arc::new(self));
        address
    }

    /// Open a rendezvous as a child of `owner`, under the ownership guard (TJ-4).
    ///
    /// `rendezvous::open` spawns the rendezvous as `owner`'s child. Keep the
    /// status lock held until the child is registered with `owner`, so the
    /// owner's shutdown cannot miss it.
    fn open<A: Actor>(owner: &Instance<A>, before_create: impl FnOnce()) -> anyhow::Result<Self> {
        let server = with_owner_accepting_children(owner, before_create, || {
            Ok(rendezvous::open::<PythonMeshExchange>(owner)?)
        })?;
        Ok(Self {
            owner: owner.self_addr().clone(),
            server,
        })
    }
}

/// Every rendezvous opened in this process, by address (TJ-5).
///
/// Nothing removes an entry. An entry stays after its rendezvous stops, so
/// the table holds one small entry per `open_rendezvous` for the life of the
/// process. This is a known limit, not an oversight: a process opens few
/// rendezvous. A stale entry can still be found. A rendezvous normally stops
/// before its owner's `__cleanup__` runs, so a `serve` from that cleanup
/// finds the entry, and the stopped rendezvous refuses the offer (TJ-7).
static OPENED: LazyLock<Mutex<HashMap<RendezvousAddr, Arc<Opened>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// What a call offers: a mesh, or the caller's own instance.
#[derive(FromPyObject)]
pub(super) enum Offered<'py> {
    /// A mesh offers its own reference, with its Python class: the class it
    /// was spawned with, or for a mesh received from a rendezvous, the class
    /// it was received as, even if the actors are a subclass of it.
    Mesh(PyRef<'py, PythonActorMesh>, Bound<'py, PyType>),
    /// An instance offers itself over its one-rank region. Only the caller's
    /// own instance may be offered (TJ-1).
    Instance(Bound<'py, PyInstance>),
}

impl ExchangeSide {
    /// Whether this side's offer is what the other side asked for: a region
    /// satisfying `expects`, and `expects_class` among the offered mesh's
    /// class ancestry (TJ-2, TJ-6).
    fn satisfies(&self, expects: &RegionPredicate, expects_class: &str) -> bool {
        expects.holds(self.offered.region())
            && self
                .offered_classes
                .iter()
                .any(|class| class == expects_class)
    }

    /// The offered mesh's own class, the first in its ancestry.
    fn offered_class(&self) -> &str {
        self.offered_classes
            .first()
            .map_or("an actor of no class", String::as_str)
    }

    /// Accept the side a pairing delivered, if it offers the region and class
    /// this side expected (TJ-2, TJ-6). Queued calls are released only after
    /// this check.
    fn accept(
        self,
        expects: &RegionPredicate,
        expects_class: &str,
    ) -> PyResult<Box<dyn SupervisableActorMesh>> {
        let received = self
            .received(expects, expects_class)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(Box::new(PythonActorMeshImpl::new_ref(received)))
    }

    /// The reference this side receives, if the delivered side satisfies
    /// what it expected (TJ-2, TJ-6).
    ///
    /// An `Equals` expectation receives the offered reference unchanged, a
    /// managed one included. A `OneRank` expectation receives one actor: the
    /// offered rank-zero member, with its own address and routes, as a
    /// detached one-rank data mesh over the canonical scalar region, the
    /// shape Python built for it at the call. The offered mesh's controller
    /// doesn't come with it, so the receiver observes the actor through the
    /// data mesh's member monitor, as for any instance offer.
    fn received(
        self,
        expects: &RegionPredicate,
        expects_class: &str,
    ) -> anyhow::Result<ActorMeshRef<PythonActor>> {
        anyhow::ensure!(
            self.satisfies(expects, expects_class),
            "the received mesh offers {} over region '{}', but this side expects {expects_class} over {expects}",
            self.offered_class(),
            self.offered.region()
        );
        match expects {
            RegionPredicate::Equals(_) => Ok(self.offered),
            RegionPredicate::OneRank => {
                let member = self
                    .offered
                    .get(0)
                    .cloned()
                    .expect("a one-rank region has rank 0");
                let id =
                    ActorMeshId::instance(Label::new("received").expect("should be a valid label"));
                Ok(ActorMeshRef::try_new_data(
                    id,
                    canonical_scalar(),
                    vec![member],
                )?)
            }
        }
    }

    /// Build what a Python caller sends: the mesh reference for what it
    /// offers with its class's ancestry, and the region and class it expects
    /// back. A pending mesh raises `ValueError`, as does an instance region
    /// with more than one rank (TJ-1).
    fn from_python(
        instance: &PyInstance,
        offered: Offered<'_>,
        expects: RegionPredicate,
        expects_class: &Bound<'_, PyType>,
    ) -> PyResult<Self> {
        let (offered, offered_class) = match offered {
            Offered::Mesh(mesh, class) => (mesh.get_inner().ready_mesh_ref()?, class),
            Offered::Instance(offered) => {
                // TJ-1: only the caller's own instance may be offered.
                let offered_addr = offered.borrow().self_addr().clone();
                if &offered_addr != instance.self_addr() {
                    return Err(PyValueError::new_err(format!(
                        "an offered instance must be the caller's own, not {offered_addr}"
                    )));
                }
                let class = offered
                    .getattr("actor_class")?
                    .cast_into::<PyType>()
                    .map_err(|_| {
                        PyValueError::new_err(format!(
                            "{offered_addr} has not recorded its actor class"
                        ))
                    })?;
                let region = offered.getattr("region")?.extract::<PyRegion>()?.inner;
                if region.num_ranks() != 1 {
                    return Err(PyValueError::new_err(format!(
                        "an offered instance needs a one-rank region, not '{region}'"
                    )));
                }
                // The instance's own actor, as the single member of a data mesh.
                // SAFETY: `PyInstance` wraps an `Instance<PythonActor>`, so the
                // actor at `self_addr()` is a `PythonActor`, the root client
                // included (`actor.rs`, "create client PythonActor"). `attest`
                // asserts that type without checking it.
                let member: ActorRef<PythonActor> = ActorRef::attest(instance.self_addr().clone());
                let id =
                    ActorMeshId::instance(Label::new("offered").expect("should be a valid label"));
                let mesh = ActorMeshRef::try_new_data(id, region, vec![member])
                    .map_err(|e| PyValueError::new_err(e.to_string()))?;
                (mesh, class)
            }
        };
        // TJ-6: the offered class's whole ancestry, so a base class matches.
        let offered_classes = offered_class
            .getattr("__mro__")?
            .try_iter()?
            .map(|base| Self::class_name(&base?))
            .collect::<PyResult<_>>()?;
        Ok(Self {
            offered,
            offered_classes,
            expects,
            expects_class: Self::class_name(expects_class.as_any())?,
        })
    }

    /// A class's name as both sides spell it: `module.qualname`.
    fn class_name(class: &Bound<'_, PyAny>) -> PyResult<String> {
        Ok(format!(
            "{}.{}",
            class.getattr("__module__")?,
            class.getattr("__qualname__")?
        ))
    }
}

/// What `serve` starts with: the rendezvous this actor opened, and the side
/// it offers there.
pub(super) struct ServeArgs {
    /// The opened rendezvous, cloned out of `OPENED` so its lock is released.
    opened: Arc<Opened>,
    /// The offer to post.
    side: ExchangeSide,
}

impl ServeArgs {
    /// Prepare a `serve` call from Python's arguments. Errors come in this
    /// order: whether this actor opened the address (TJ-5), then whether
    /// the offer is valid (TJ-1). Nothing is posted.
    pub(super) fn from_python(
        instance: &PyInstance,
        address: &RendezvousAddr,
        offered: Offered<'_>,
        expects: RegionPredicate,
        expects_class: &Bound<'_, PyType>,
    ) -> PyResult<Self> {
        let opened = OPENED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(address)
            .cloned()
            .filter(|opened| &opened.owner == instance.self_addr())
            .ok_or_else(|| {
                PyValueError::new_err(format!(
                    "the rendezvous at {address} wasn't opened by this actor"
                ))
            })?;
        let side = ExchangeSide::from_python(instance, offered, expects, expects_class)?;
        Ok(Self { opened, side })
    }

    /// Post the offer and return the connector's mesh, pending. The server
    /// sets no deadline: the mesh resolves when a connector pairs, or fails
    /// if the rendezvous stops in order with the offer in its queue (RDV-7).
    /// A rendezvous that stopping has closed to new messages refuses the
    /// offer, which raises `RuntimeError` here, and no mesh is returned
    /// (TJ-7).
    pub(super) fn post(self, instance: &PyInstance) -> PyResult<PythonActorMesh> {
        let Self { opened, side } = self;
        let (expects, expects_class) = (side.expects.clone(), side.expects_class.clone());

        // Use Monarch's runtime for the port and the post below.
        let _runtime = get_tokio_runtime().enter();
        // The rendezvous sends the connector's side to this port on a match,
        // or `Served::Failed` if it stops with the offer queued.
        let (result, mut results) = instance.open_port::<Served<ExchangeSide>>();
        opened
            .server
            .serve(&**instance, side, result.bind())
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        // TJ-2: the existing queue drives this shared future and holds calls
        // until the pairing supplies the reference.
        let paired = async move {
            match results
                .recv()
                .await
                .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            {
                Served::Paired { peer } => peer.accept(&expects, &expects_class),
                Served::Failed { reason } => Err(PyRuntimeError::new_err(format!(
                    "the offer failed: {reason}"
                ))),
            }
        };
        Ok(PythonActorMesh::new(paired, true))
    }
}

/// What `connect` starts with: where to connect, how long to wait for a
/// pairing, and the side it sends.
pub(super) struct ConnectArgs {
    /// The rendezvous to connect to.
    address: RendezvousAddr,
    /// How long to wait for a pairing.
    wait: Duration,
    /// The value sent with the request.
    side: ExchangeSide,
}

impl ConnectArgs {
    /// Prepare a `connect` call from Python's arguments. Errors come in this
    /// order: the timeout, then the offer (TJ-1). Nothing is sent.
    pub(super) fn from_python(
        instance: &PyInstance,
        address: &RendezvousAddr,
        offered: Offered<'_>,
        expects: RegionPredicate,
        expects_class: &Bound<'_, PyType>,
        timeout_secs: f64,
    ) -> PyResult<Self> {
        let wait = Self::parse_wait(timeout_secs)?;
        let side = ExchangeSide::from_python(instance, offered, expects, expects_class)?;
        Ok(Self {
            address: address.clone(),
            wait,
            side,
        })
    }

    /// Check a connection timeout against the local maximum (TJ-1).
    ///
    /// The rendezvous's own configured maximum still decides.
    fn parse_wait(timeout_secs: f64) -> PyResult<Duration> {
        let wait = Duration::try_from_secs_f64(timeout_secs)
            .map_err(|e| PyValueError::new_err(format!("invalid timeout {timeout_secs}: {e}")))?;
        let max = global::get(RENDEZVOUS_MAX_WAIT);
        if wait.is_zero() || wait > max {
            return Err(PyValueError::new_err(format!(
                "invalid timeout {timeout_secs}: must be positive and at most {max:?}"
            )));
        }
        Ok(wait)
    }

    /// Send the request and return the offered mesh, pending. A rejection,
    /// an expiry, or a region or class mismatch fails the mesh, not the
    /// caller (TJ-3).
    pub(super) fn start(self, instance: &PyInstance) -> PyResult<PythonActorMesh> {
        let Self {
            address,
            wait,
            side,
        } = self;
        let (expects, expects_class) = (side.expects.clone(), side.expects_class.clone());
        // The connecting instance, owned by the future that posts the request.
        let cx = instance.clone_for_py();
        // TJ-2: the existing queue drives this shared future at once, and holds
        // calls until the pairing supplies the reference. No observation starts
        // another request. Cancelling a Python wait leaves the request running.
        let paired = async move {
            let served = rendezvous::connect::<PythonMeshExchange>(&cx, &address, side, wait)
                .await
                // Report a native connection failure to Python. Each one fails
                // only the pending mesh (TJ-3).
                .map_err(|error| match error {
                    ConnectError::Rejected { reason } => PyValueError::new_err(format!(
                        "the rendezvous rejected the connection: {reason}"
                    )),
                    ConnectError::Expired | ConnectError::TimedOut { .. } => {
                        PyTimeoutError::new_err(error.to_string())
                    }
                    other => PyRuntimeError::new_err(other.to_string()),
                })?;
            served.accept(&expects, &expects_class)
        };
        Ok(PythonActorMesh::new(paired, true))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use async_trait::async_trait;
    use hyperactor::Proc;
    use hyperactor::ProcAddr;
    use hyperactor::actor::ActorStatus;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::id::ProcId;
    use hyperactor::id::Uid;
    use ndslice::extent;
    use serde_json::json;

    use super::*;

    const WAIT: Duration = Duration::from_secs(30);

    /// A one-rank data mesh over a made-up actor, with `region`. Its member
    /// is never messaged.
    fn side(offered: Region, expects: impl Into<RegionPredicate>) -> ExchangeSide {
        let proc_addr = ProcAddr::new(
            ProcId::new(Uid::Instance(1, None), Some(Label::new("local").unwrap())),
            ChannelAddr::Local(1).into(),
        );
        let members = (0..offered.num_ranks())
            .map(|rank| ActorRef::attest(proc_addr.actor_addr(format!("member{rank}"))))
            .collect();
        let id = ActorMeshId::instance(Label::new("test").unwrap());
        ExchangeSide {
            offered: ActorMeshRef::try_new_data(id, offered, members).unwrap(),
            offered_classes: vec!["test.Probe".into(), "test.Actor".into()],
            expects: expects.into(),
            expects_class: "test.Actor".into(),
        }
    }

    impl From<Region> for RegionPredicate {
        fn from(region: Region) -> Self {
            Self::Equals(region)
        }
    }

    fn scalar() -> Region {
        extent!().into()
    }

    fn gpus() -> Region {
        Region::try_from_parts(vec!["gpus".into()], 1, vec![2], vec![2]).unwrap()
    }

    // TJ-2: see the parent module's registry. Matching expectations in both
    // directions pair.
    #[test]
    fn matching_expectations_pair() {
        let server = side(gpus(), scalar());
        let connector = side(scalar(), gpus());
        assert_eq!(PythonMeshExchange::check(&server, &connector), Ok(()));
    }

    // TJ-2: a mismatch in either direction refuses the pairing, and the
    // reason names the side whose expectation failed.
    #[test]
    fn a_mismatch_in_either_direction_is_refused() {
        let same_sizes = Region::try_from_parts(vec!["gpus".into()], 0, vec![2], vec![1]).unwrap();
        let server = side(gpus(), scalar());
        let connector_expecting_another_region = side(scalar(), same_sizes);
        let error =
            PythonMeshExchange::check(&server, &connector_expecting_another_region).unwrap_err();
        assert!(error.reason.contains("the connector expects"), "{error}");

        let connector_offering_another_region = side(gpus(), gpus());
        let error =
            PythonMeshExchange::check(&server, &connector_offering_another_region).unwrap_err();
        assert!(error.reason.contains("the server expects"), "{error}");
    }

    // TJ-6: see the parent module's registry. A class outside the offered
    // mesh's class ancestry is refused in either direction; the offered class
    // itself and a base class both match.
    #[test]
    fn classes_are_checked_in_both_directions() {
        let server = side(gpus(), scalar());
        let mut connector = side(scalar(), gpus());
        for matching in ["test.Probe", "test.Actor"] {
            connector.expects_class = matching.into();
            assert_eq!(PythonMeshExchange::check(&server, &connector), Ok(()));
        }

        connector.expects_class = "test.Trainer".into();
        let error = PythonMeshExchange::check(&server, &connector).unwrap_err();
        assert!(
            error.reason.contains("the connector expects test.Trainer"),
            "{error}"
        );

        let connector = side(scalar(), gpus());
        let mut server = side(gpus(), scalar());
        server.expects_class = "test.Trainer".into();
        let error = PythonMeshExchange::check(&server, &connector).unwrap_err();
        assert!(
            error.reason.contains("the server expects test.Trainer"),
            "{error}"
        );
    }

    // TJ-1: a region decoded from the wire must pass the checked
    // constructor, so a request with a malformed region fails to decode and
    // never reaches the pairing check. The rendezvous rejects a request it
    // can't decode and keeps the offer.
    #[test]
    fn a_malformed_decoded_region_is_refused() {
        let mut request = serde_json::to_value(side(scalar(), gpus())).unwrap();
        request["expects"] =
            json!({"labels": ["gpus"], "slice": {"offset": 1, "sizes": [2], "strides": []}});
        assert!(serde_json::from_value::<ExchangeSide>(request).is_err());
    }

    // TJ-2, TJ-6: the receiver refuses a reference whose region or class
    // isn't the one it expected, before any queued call can use it. The
    // offered class and a base class both match.
    #[test]
    fn the_receiver_checks_the_region_and_class_it_receives() {
        // Formatting a `PyErr` needs the interpreter.
        pyo3::Python::initialize();
        let peer = side(gpus(), scalar());
        for matching in ["test.Probe", "test.Actor"] {
            assert!(peer.clone().accept(&gpus().into(), matching).is_ok());
        }

        let error = peer
            .clone()
            .accept(&scalar().into(), "test.Probe")
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("this side expects test.Probe over region"),
            "{error}"
        );

        let error = peer.accept(&gpus().into(), "test.Trainer").err().unwrap();
        assert!(
            error
                .to_string()
                .contains("the received mesh offers test.Probe over region"),
            "{error}"
        );
        assert!(
            error.to_string().contains("this side expects test.Trainer"),
            "{error}"
        );
    }

    /// One actor at physical offset 3 of a labeled mesh.
    fn labeled_one_rank() -> Region {
        Region::try_from_parts(vec!["gpus".into()], 3, vec![1], vec![2]).unwrap()
    }

    // TJ-2: `OneRank` admits a single actor whatever its region, in either
    // direction, and refuses more than one rank.
    #[test]
    fn one_rank_admits_any_single_actor() {
        for offered in [scalar(), labeled_one_rank()] {
            let server = side(offered.clone(), RegionPredicate::OneRank);
            let connector = side(offered, RegionPredicate::OneRank);
            assert_eq!(PythonMeshExchange::check(&server, &connector), Ok(()));
        }
        let two_ranks = side(gpus(), scalar());
        let error =
            PythonMeshExchange::check(&two_ranks, &side(scalar(), RegionPredicate::OneRank))
                .unwrap_err();
        assert!(
            error
                .reason
                .contains("the connector expects test.Actor over any one-rank region"),
            "{error}"
        );
    }

    // TJ-2: a concrete region means exactly that region. The scalar region
    // refuses a labeled single actor, and a zero-dimensional region at
    // another offset is a different region.
    #[test]
    fn a_concrete_region_stays_exact() {
        let server = side(labeled_one_rank(), scalar());
        assert!(PythonMeshExchange::check(&server, &side(scalar(), scalar())).is_err());
        let offset_three = Region::try_from_parts(vec![], 3, vec![], vec![]).unwrap();
        let server = side(scalar(), scalar());
        assert!(PythonMeshExchange::check(&server, &side(scalar(), offset_three)).is_err());
    }

    // TJ-2: a `OneRank` receiver gets the offered member itself, over the
    // canonical scalar region; an `Equals` receiver gets the offered
    // reference unchanged.
    #[test]
    fn one_rank_receives_the_offered_member_with_the_scalar_shape() {
        let peer = side(labeled_one_rank(), scalar());
        let offered_member = peer.offered.get(0).cloned().unwrap();
        let received = peer
            .clone()
            .received(&RegionPredicate::OneRank, "test.Actor")
            .unwrap();
        assert_eq!(received.region(), &canonical_scalar());
        assert_eq!(received.get(0), Some(&offered_member));

        let received = peer
            .received(&labeled_one_rank().into(), "test.Actor")
            .unwrap();
        assert_eq!(received.region(), &labeled_one_rank());

        let error = side(gpus(), scalar())
            .received(&RegionPredicate::OneRank, "test.Actor")
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("this side expects test.Actor over any one-rank region"),
            "{error}"
        );
    }

    // TJ-1: an invalid or over-maximum timeout fails before sending.
    #[test]
    fn invalid_timeouts_are_refused() {
        for timeout in [0.0, -1.0, f64::NAN, f64::INFINITY, 1e300, 601.0] {
            assert!(ConnectArgs::parse_wait(timeout).is_err(), "{timeout}");
        }
        assert_eq!(
            ConnectArgs::parse_wait(10.0).unwrap(),
            Duration::from_secs(10)
        );
    }

    /// Hands a clone of its instance to the test, the way the root client's
    /// instance is used from a thread outside its serving loop, and reports
    /// when its cleanup runs.
    #[derive(Debug)]
    struct Owner {
        instance: tokio::sync::mpsc::UnboundedSender<Instance<Owner>>,
        cleaned_up: mpsc::SyncSender<()>,
    }

    #[async_trait]
    impl Actor for Owner {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            self.instance
                .send(this.clone_for_py())
                .expect("the test is waiting for the instance");
            Ok(())
        }

        async fn cleanup(
            &mut self,
            _this: &Instance<Self>,
            _err: Option<&hyperactor::actor::ActorError>,
        ) -> anyhow::Result<()> {
            let _ = self.cleaned_up.send(());
            Ok(())
        }
    }

    /// An owner whose cleanup waits for the test, so it stays `Stopping`
    /// until the test releases it.
    #[derive(Debug)]
    struct HeldOwner {
        instance: tokio::sync::mpsc::UnboundedSender<Instance<HeldOwner>>,
        release: Option<tokio::sync::oneshot::Receiver<()>>,
    }

    #[async_trait]
    impl Actor for HeldOwner {
        async fn init(&mut self, this: &Instance<Self>) -> anyhow::Result<()> {
            self.instance
                .send(this.clone_for_py())
                .expect("the test is waiting for the instance");
            Ok(())
        }

        async fn cleanup(
            &mut self,
            _this: &Instance<Self>,
            _err: Option<&hyperactor::actor::ActorError>,
        ) -> anyhow::Result<()> {
            if let Some(release) = self.release.take() {
                let _ = release.await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_stopping_owner_gets_no_rendezvous() {
        // TJ-4: an owner that is stopping gets no new rendezvous, although
        // Hyperactor would let its cleanup spawn children.
        let proc = Proc::isolated();
        let (instance_tx, mut instance_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release, held) = tokio::sync::oneshot::channel();
        let handle = proc.spawn(HeldOwner {
            instance: instance_tx,
            release: Some(held),
        });
        let owner = tokio::time::timeout(WAIT, instance_rx.recv())
            .await
            .expect("the owner starts")
            .expect("the owner sends its instance");
        handle.drain_and_stop("test").unwrap();
        let mut status = owner.status().clone();
        tokio::time::timeout(WAIT, status.wait_for(ActorStatus::is_stopping))
            .await
            .expect("the owner starts stopping")
            .unwrap();

        let error = Opened::open(&owner, || {})
            .err()
            .expect("a stopping owner must not get a rendezvous");
        assert!(error.to_string().contains("is stopping"), "{error}");

        release.send(()).unwrap();
        tokio::time::timeout(WAIT, handle)
            .await
            .expect("the owner stops once its cleanup is released");
    }

    #[tokio::test]
    async fn a_stopped_owner_gets_no_rendezvous() {
        // TJ-4: a terminal owner cannot leave a new rendezvous alive.
        let proc = Proc::isolated();
        let (instance_tx, mut instance_rx) = tokio::sync::mpsc::unbounded_channel();
        let (cleaned_up, _) = mpsc::sync_channel(1);
        let handle = proc.spawn(Owner {
            instance: instance_tx,
            cleaned_up,
        });
        let owner = tokio::time::timeout(WAIT, instance_rx.recv())
            .await
            .expect("the owner starts")
            .expect("the owner sends its instance");
        handle.drain_and_stop("test").unwrap();
        tokio::time::timeout(WAIT, handle.clone())
            .await
            .expect("the owner stops");

        let error = Opened::open(&owner, || {})
            .err()
            .expect("a stopped owner must not get a rendezvous");
        assert!(error.to_string().contains("is stopped"), "{error}");
    }

    // A stop requested between the check and the child's creation cannot take
    // effect until the child is linked, so the owner's teardown stops it.
    // Without the status guard, teardown finishes during the wait below and
    // the rendezvous outlives its owner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stop_racing_open_still_stops_the_rendezvous() {
        // TJ-4: the status lock connects opening to owner teardown.
        let proc = Proc::isolated();
        let (instance_tx, mut instance_rx) = tokio::sync::mpsc::unbounded_channel();
        let (cleaned_up_tx, cleaned_up) = mpsc::sync_channel(1);
        let handle = proc.spawn(Owner {
            instance: instance_tx,
            cleaned_up: cleaned_up_tx,
        });
        let owner = tokio::time::timeout(WAIT, instance_rx.recv())
            .await
            .expect("the owner starts")
            .expect("the owner sends its instance");

        let stopper = handle.clone();
        let (address, cleaned_up_during_open) = tokio::task::spawn_blocking(move || {
            let mut cleaned_up_during_open = false;
            let opened = Opened::open(&owner, || {
                stopper.drain_and_stop("racing open").unwrap();
                // Do not read the owner's status here: that read would
                // queue behind the stop's pending status write.
                cleaned_up_during_open =
                    cleaned_up.recv_timeout(Duration::from_millis(500)).is_ok();
            })
            .expect("the owner was running when the open checked");
            (opened.server.address().clone(), cleaned_up_during_open)
        })
        .await
        .unwrap();
        assert!(
            !cleaned_up_during_open,
            "the owner must not finish stopping while the open holds its status"
        );

        tokio::time::timeout(WAIT, handle)
            .await
            .expect("the owner stops after the open");
        // A stopped actor leaves the proc's registry; one still registered
        // must be on its way to a terminal status. Without the status guard,
        // the rendezvous stays registered and running, so this wait fails.
        if let Some(rendezvous) = proc.get_instance(address.actor_addr()) {
            let mut status = rendezvous.status().clone();
            tokio::time::timeout(WAIT, status.wait_for(ActorStatus::is_terminal))
                .await
                .expect("the owner's teardown stops the rendezvous")
                .unwrap();
        }
    }
}
