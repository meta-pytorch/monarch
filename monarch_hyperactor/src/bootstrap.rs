/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::collections::HashMap;
use std::future::Future;

use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream;
use hyperactor::ActorAddr;
use hyperactor::ActorRef;
use hyperactor::Client;
use hyperactor::Gateway;
use hyperactor::Location;
use hyperactor::ProcAddr;
use hyperactor::ProcId;
use hyperactor::channel::ChannelAddr;
use hyperactor::context;
use hyperactor::id::Label;
use hyperactor_mesh::bootstrap::BootstrapCommand;
use hyperactor_mesh::bootstrap::HostSpec;
use hyperactor_mesh::bootstrap::OfferedHost;
use hyperactor_mesh::bootstrap::bootstrap;
use hyperactor_mesh::bootstrap::host_for_attach;
use hyperactor_mesh::host::query_service_proc;
use hyperactor_mesh::host_mesh::HostAgent;
use hyperactor_mesh::host_mesh::HostMesh;
use hyperactor_mesh::host_mesh::host_agent::AttachOffers;
use hyperactor_mesh::mesh_id::HostMeshId;
use hyperactor_remote::rendezvous::Accepted;
use monarch_types::MapPyErr;
use pyo3::Bound;
use pyo3::FromPyObject;
use pyo3::Py;
use pyo3::PyAny;
use pyo3::PyErr;
use pyo3::PyResult;
use pyo3::Python;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyValueError;
use pyo3::pyclass;
use pyo3::pyfunction;
use pyo3::pymethods;
use pyo3::types::PyAnyMethods;
use pyo3::types::PyModule;
use pyo3::types::PyModuleMethods;
use pyo3::types::PyType;
use pyo3::wrap_pyfunction;

use crate::handle::PyHandle;
use crate::host_mesh::PyHostMesh;
use crate::runtime::GilSite;
use crate::runtime::monarch_with_gil;

const SERVICE_ADDRESS_FORMAT: &str = "expected a core address or Via location such as 'tcp://host:4444' or 'worker.tcp://host:4444', or a concrete service ProcAddr such as 'service<gVQHWd9h6Km>@tcp://host:4444'";

/// Upper bound on concurrent service proc queries during attach.
const WORKER_QUERY_CONCURRENCY: usize = 128;

fn service_address_parse_error(address: &str, error: impl std::fmt::Display) -> anyhow::Error {
    anyhow::anyhow!("invalid worker address {address:?}: {error}; {SERVICE_ADDRESS_FORMAT}")
}

fn service_proc_id_and_location(address: &str) -> (ProcId, &str) {
    // TODO: Remove this manual parse by either avoiding reserved-port addresses
    // here or making listener-preserving ProcAddr parsing a first-class API.
    if let Some((proc_id, location)) = address.split_once('@')
        && let Ok(proc_id) = proc_id.parse::<ProcId>()
    {
        return (proc_id, location);
    }

    (
        ProcId::instance(Label::strip(hyperactor_mesh::host::SERVICE_PROC_NAME)),
        address,
    )
}

fn into_dial_location(location: Location) -> Location {
    match location {
        Location::Addr(addr) => addr.into_dial_addr().into(),
        Location::Via(uid, inner) => into_dial_location(*inner).with_via(uid),
    }
}

/// A parsed worker address passed to [`attach_to_workers`].
#[derive(Debug, PartialEq)]
enum ServiceAddress {
    /// A service ProcAddr naming the worker's identity.
    Proc(ProcAddr),
    /// A frontend location whose current incarnation is discovered through
    /// its core address and top-down attachment path.
    Frontend(Location),
}

impl ServiceAddress {
    async fn resolve(self, cx: &impl context::Actor) -> anyhow::Result<ProcAddr> {
        match self {
            Self::Proc(proc_addr) => Ok(proc_addr),
            Self::Frontend(location) => query_service_proc(cx, location).await,
        }
    }
}

fn parse_service_address(address: &str) -> anyhow::Result<ServiceAddress> {
    let Ok(proc_addr) = address.parse::<ProcAddr>() else {
        let location = address
            .parse::<Location>()
            .map_err(|error| service_address_parse_error(address, error))?;
        return Ok(ServiceAddress::Frontend(into_dial_location(location)));
    };

    anyhow::ensure!(
        proc_addr.uid().is_instance(),
        "service proc must have an instance id"
    );
    Ok(ServiceAddress::Proc(ProcAddr::new(
        proc_addr.id().clone(),
        into_dial_location(proc_addr.location().clone()),
    )))
}

/// Parses a service address without discarding serve-only resources.
///
/// [`ProcAddr`] contains the parsed [`ChannelAddr`], but it cannot retain the
/// [`std::net::TcpListener`] adopted from an `fdNNN` address. Parsing the
/// channel URL here preserves that listener for the host. We also cannot use
/// [`ProcAddr::addr`] because it peels [`Location::Via`], which is not a valid
/// frontend bind specification.
fn parse_service_proc_addr_for_serve(
    address: &str,
) -> anyhow::Result<(ProcAddr, Option<std::net::TcpListener>)> {
    let (proc_id, location) = service_proc_id_and_location(address);
    anyhow::ensure!(
        proc_id.uid().is_instance(),
        "service proc must have an instance id"
    );
    let (addr, listener) = ChannelAddr::from_zmq_url_with_listener(location)
        .map_err(|error| service_address_parse_error(address, error))?;
    Ok((ProcAddr::new(proc_id, addr.into()), listener))
}

#[pyfunction]
#[pyo3(signature = ())]
pub fn bootstrap_main(py: Python) -> PyResult<Bound<PyAny>> {
    hyperactor::internal_macro_support::tracing::debug!("entering async bootstrap");
    crate::runtime::future_into_py::<_, i32>(py, async move {
        bootstrap()
            .await
            .map_err(|e| PyRuntimeError::new_err(format!("{:?}", e)))
    })
}

fn prepare_worker_loop(
    address: &str,
    exit_on_shutdown: bool,
) -> PyResult<impl Future<Output = PyResult<()>> + Send + 'static> {
    let (service_proc_addr, listener) = parse_service_proc_addr_for_serve(address)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    // Check if we're running in a PAR/XAR build by looking for FB_XAR_INVOKED_NAME environment variable
    let invoked_name = std::env::var("FB_XAR_INVOKED_NAME");

    let command = Some(if let Ok(invoked_name) = invoked_name {
        // For PAR/XAR builds: use argv[0] from Python's sys.argv as the current executable
        let current_exe = std::path::PathBuf::from(&invoked_name);

        // For PAR/XAR builds: set PAR_MAIN_OVERRIDE and no additional args
        BootstrapCommand {
            program: current_exe,
            arg0: Some(invoked_name),
            args: vec![],
            env: HashMap::from([(
                "PAR_MAIN_OVERRIDE".to_string(),
                "monarch._src.actor.bootstrap_main".to_string(),
            )]),
            ..Default::default()
        }
    } else {
        // For regular Python builds: use argv[0] to preserve the original
        // invocation path.  current_exe() resolves symlinks, which breaks
        // virtual environments — the resolved path doesn't find pyvenv.cfg
        // so site-packages aren't activated in subprocesses.
        let current_exe = std::env::args()
            .next()
            .map(std::path::PathBuf::from)
            .or_else(|| std::env::current_exe().ok())
            .ok_or_else(|| {
                pyo3::PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                    "Failed to determine current executable",
                )
            })?;
        let current_exe_str = current_exe.to_string_lossy().to_string();
        BootstrapCommand {
            program: current_exe,
            arg0: Some(current_exe_str),
            args: vec![
                "-m".to_string(),
                "monarch._src.actor.bootstrap_main".to_string(),
            ],
            ..Default::default()
        }
    });

    Ok(async move {
        let OfferedHost {
            agent,
            shutdown,
            offers,
            client,
        } = host_for_attach(HostSpec {
            command,
            exit_on_shutdown,
            listener,
            ..HostSpec::new(service_proc_addr, Gateway::new())
        })
        .await
        .map_pyerr()?;
        // No halt() here: `host_for_attach` was given the same
        // `exit_on_shutdown`, so `DrainedHostShutdown::stop_and_join` already
        // calls `std::process::exit(0)` when it is true. Anything after it
        // only runs on the embedded (`exit_on_shutdown == false`) path.
        let stopped = shutdown.stop_and_join();
        // Accept alongside shutdown, not as a detached task: when shutdown
        // completes, the accepting is dropped, so an accept waiting for its result
        // never delays the return or the process exit.
        tokio::pin!(stopped);
        tokio::select! {
            () = &mut stopped => return Ok(()),
            () = accept_attach(agent.bind::<HostAgent>(), offers, client) => {}
        }
        stopped.await;
        Ok(())
    })
}

/// Offer the host agent for attach, one offer at a time, and accept again as
/// each pairing commits, without waiting for that client's configuration
/// (HM-5). So any number of clients can attach. Return once the
/// agent's rendezvous has closed, when host shutdown begins.
async fn accept_attach(agent: ActorRef<HostAgent>, offers: AttachOffers, client: Client) {
    let (result, mut results) = client.open_port::<Accepted<ActorAddr>>();
    let result = result.bind();
    loop {
        if let Err(error) = offers.accept(&client, agent.clone(), result.clone()) {
            tracing::info!(%error, "worker stopped offering its host for attach");
            return;
        }
        match results.recv().await {
            Ok(Accepted::Paired { peer }) => {
                tracing::info!(client = %peer, "a client paired with this worker's host");
            }
            Ok(Accepted::Failed { reason }) => {
                tracing::info!(reason, "worker stopped offering its host for attach");
                return;
            }
            Err(error) => {
                tracing::warn!(%error, "the attach result port failed");
                return;
            }
        }
    }
}

fn start_worker_loop(address: &str, exit_on_shutdown: bool) -> PyResult<PyHandle> {
    Ok(PyHandle::spawn(prepare_worker_loop(
        address,
        exit_on_shutdown,
    )?))
}

/// Start a worker loop that exits the process after host shutdown.
#[pyfunction]
pub fn start_worker_loop_forever(_py: Python<'_>, address: &str) -> PyResult<PyHandle> {
    start_worker_loop(address, true)
}

/// Start an embedded worker loop and observe it through a Handle.
#[pyfunction]
pub fn start_worker_loop_until_shutdown(_py: Python<'_>, address: &str) -> PyResult<PyHandle> {
    start_worker_loop(address, false)
}

/// A worker address passed from Python to `attach_to_workers`.
///
/// Python can supply the address directly, or a Handle that produces it later.
#[derive(FromPyObject)]
pub enum WorkerAddress {
    /// The worker's address, already available as a string.
    Address(String),
    /// A Handle whose result is the worker's address as a Python string.
    Handle(Py<PyHandle>),
}

/// Create a native `HostMesh` from existing hosts identified by worker-server
/// addresses. Return a Handle that resolves to its `PyHostMesh` wrapper.
///
/// Each worker server runs a `HostAgent` that can start and manage user
/// processes. This call waits for any pending worker addresses, pairs with
/// each agent through the agent's rendezvous, sends the caller's configuration
/// to those agents, and waits for their acknowledgements. It does not start
/// the servers or spawn user processes.
///
/// A worker location resolves the current service identity through its core
/// address and attachment path. A concrete `service<uid>@location` skips
/// discovery. Queries and subsequent actor traffic use the existing runtime's
/// upstream attachment when present.
///
/// Python's `attach_to_workers()` stores this Handle in the public `HostMesh`
/// object it returns.
///
/// The operation starts when called and continues if the Handle is dropped.
/// Waiting on the Handle returns the `PyHostMesh` or raises an
/// address-resolution, address-parsing or attachment error.
#[pyfunction]
#[pyo3(signature = (instance, workers, name=None))]
pub fn attach_to_workers(
    py: Python<'_>,
    instance: &crate::context::PyInstance,
    workers: Vec<WorkerAddress>,
    name: Option<&str>,
) -> PyHandle {
    // Both cases produce a future yielding a Rust address string. Boxing gives
    // them the same type so `try_join_all` below can await them together.
    let tasks = workers
        .into_iter()
        .map(|worker| match worker {
            // The string is already available, so this future is immediately ready.
            WorkerAddress::Address(address) => async move { Ok(address) }.boxed(),
            WorkerAddress::Handle(handle) => {
                // Borrow the Python Handle while this binding holds the GIL.
                // The resulting owned Rust future can wait without holding the GIL.
                let observer = handle.borrow(py).wait_future();
                async move {
                    let value = observer.await?;
                    // The result is a Python object; extracting its address string
                    // requires the GIL.
                    monarch_with_gil(GilSite::Convert, |py| value.extract::<String>(py)).await
                }
                .boxed()
            }
        })
        .collect::<Vec<_>>();

    // `Label::strip` (vs. `Label::new`) sanitizes user-supplied names — lowercases,
    // drops illegal characters, falls back to "nil" if empty. Callers pass names
    // derived from experiment / job names that may contain uppercase or punctuation;
    // rejecting them surfaces as an opaque PyException far from the input site.
    let name = HostMeshId::instance(Label::strip(name.unwrap_or("hosts")));
    let instance = instance.clone();
    // Start the attachment on Tokio; the returned Handle observes its result.
    PyHandle::spawn(async move {
        // Wait concurrently for every worker address to become available.
        let results = try_join_all(tasks).await?;

        // Parse each string into the worker's service ProcAddr, querying bare
        // frontend addresses for it. That proc hosts the HostAgent; no proc is
        // created here.
        let service_addresses = results
            .iter()
            .map(|address| parse_service_address(address))
            .collect::<Result<Vec<_>, _>>()?;
        let service_procs: Vec<ProcAddr> = stream::iter(service_addresses)
            .map(|address| address.resolve(&*instance))
            .buffered(WORKER_QUERY_CONCURRENCY)
            .try_collect()
            .await?;

        // Locate the HostAgent in each service proc, pair with it, send the
        // caller's configuration, and wait for every agent to acknowledge it.
        let host_mesh = HostMesh::attach(&*instance, name, service_procs)
            .await
            .map_err(attach_error)?;

        // Return the native host mesh in its Python-facing wrapper.
        Ok(PyHostMesh::new_owned(host_mesh))
    })
}

/// One host that `attach_to_workers` failed to attach.
#[pyclass(
    name = "AttachFailure",
    module = "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    frozen,
    eq,
    hash,
    from_py_object
)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AttachFailure {
    /// The host's channel address, as the error message prints it.
    #[pyo3(get)]
    host: String,
    /// The host's service proc address, which keeps any `Via` route, so two
    /// hosts behind one gateway stay distinct.
    #[pyo3(get)]
    address: String,
    /// The step that failed: `"pairing"` or `"configuration"`.
    #[pyo3(get)]
    phase: String,
    /// Whether the host failed by not answering in time.
    #[pyo3(get)]
    timed_out: bool,
    /// Why the host failed.
    #[pyo3(get)]
    reason: String,
}

#[pymethods]
impl AttachFailure {
    #[new]
    fn new(host: String, address: String, phase: String, timed_out: bool, reason: String) -> Self {
        Self {
            host,
            address,
            phase,
            timed_out,
            reason,
        }
    }

    fn __reduce__<'py>(
        slf: &Bound<'py, Self>,
    ) -> (Bound<'py, PyType>, (String, String, String, bool, String)) {
        let this = slf.get();
        (
            slf.get_type(),
            (
                this.host.clone(),
                this.address.clone(),
                this.phase.clone(),
                this.timed_out,
                this.reason.clone(),
            ),
        )
    }

    fn __repr__(&self) -> String {
        format!(
            "AttachFailure(host={:?}, address={:?}, phase={:?}, timed_out={}, reason={:?})",
            self.host, self.address, self.phase, self.timed_out, self.reason
        )
    }
}

/// Raised by `attach_to_workers` when pairing or the configuration push fails
/// on any host. It is a `RuntimeError` whose message has one line per failed
/// host, starting with the host's channel address, and its `failures` name
/// each failed host. A host that refuses to pair, because it isn't offered or
/// is shutting down, didn't time out. Failures before pairing, such as an
/// address future that raises, an address that doesn't parse, or a failed
/// discovery, raise what they raise today.
#[pyclass(
    name = "AttachError",
    module = "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    extends = PyRuntimeError,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct AttachError {
    message: String,
    /// One entry per failed host.
    #[pyo3(get)]
    failures: Vec<AttachFailure>,
}

#[pymethods]
impl AttachError {
    #[new]
    fn new(message: String, failures: Vec<AttachFailure>) -> Self {
        Self { message, failures }
    }

    fn __str__(&self) -> String {
        self.message.clone()
    }

    /// Pickle like a `RuntimeError`, keeping the instance's own attributes,
    /// such as notes added before it crosses an endpoint.
    fn __reduce__<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<(
        Bound<'py, PyType>,
        (String, Vec<AttachFailure>),
        Option<Bound<'py, PyAny>>,
    )> {
        let state = slf.getattr("__dict__").ok();
        let this = slf.borrow();
        Ok((
            slf.get_type(),
            (this.message.clone(), this.failures.clone()),
            state,
        ))
    }

    fn __repr__(&self) -> String {
        format!("AttachError({:?})", self.message)
    }
}

/// Raise an attach failure in Python. A failure that names failed hosts, at
/// pairing or configuration, is an [`AttachError`]; any other stays a
/// `RuntimeError`.
fn attach_error(error: hyperactor_mesh::Error) -> PyErr {
    let failures = match &error {
        hyperactor_mesh::Error::PairingFailed(pairing) => Some(
            pairing
                .failures
                .iter()
                .map(|(address, failure)| AttachFailure {
                    host: address.addr().to_string(),
                    address: address.to_string(),
                    phase: "pairing".to_string(),
                    timed_out: failure.is_timeout(),
                    reason: failure.to_string(),
                })
                .collect::<Vec<_>>(),
        ),
        hyperactor_mesh::Error::ConfigPushFailed(push) => Some(
            push.failures
                .iter()
                .map(|(host, address, failure)| AttachFailure {
                    host: host.to_string(),
                    address: address.to_string(),
                    phase: "configuration".to_string(),
                    timed_out: failure.is_timeout(),
                    reason: failure.to_string(),
                })
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    let error = anyhow::anyhow!("attach failed: {}", error);
    match failures {
        // The message `PyErr::from` would give the `RuntimeError`.
        Some(failures) => PyErr::new::<AttachError, _>((format!("{error:?}"), failures)),
        None => PyErr::from(error),
    }
}

pub fn register_python_bindings(hyperactor_mod: &Bound<'_, PyModule>) -> PyResult<()> {
    hyperactor_mod.add_class::<AttachFailure>()?;
    hyperactor_mod.add_class::<AttachError>()?;

    let f = wrap_pyfunction!(bootstrap_main, hyperactor_mod)?;
    f.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    )?;
    hyperactor_mod.add_function(f)?;

    let f = wrap_pyfunction!(start_worker_loop_forever, hyperactor_mod)?;
    f.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    )?;
    hyperactor_mod.add_function(f)?;

    let f = wrap_pyfunction!(start_worker_loop_until_shutdown, hyperactor_mod)?;
    f.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    )?;
    hyperactor_mod.add_function(f)?;

    let f = wrap_pyfunction!(attach_to_workers, hyperactor_mod)?;
    f.setattr(
        "__module__",
        "monarch._rust_bindings.monarch_hyperactor.bootstrap",
    )?;
    hyperactor_mod.add_function(f)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd;
    use std::os::fd::AsRawFd;
    use std::os::fd::IntoRawFd;
    use std::os::fd::OwnedFd;
    use std::os::fd::RawFd;

    use nix::errno::Errno;
    use nix::libc;
    use nix::sys::socket::AddressFamily;
    use nix::sys::socket::SockFlag;
    use nix::sys::socket::SockType;
    use nix::sys::socket::SockaddrIn;
    use nix::sys::socket::bind;
    use nix::sys::socket::getsockname;
    use nix::sys::socket::socket;
    use nix::unistd::dup;
    use pyo3::PyErr;
    use pyo3::PyTypeInfo;

    use super::*;
    use crate::runtime::monarch_with_gil_blocking;

    fn parse_proc_worker_address(address: &str) -> ProcAddr {
        match parse_service_address(address).unwrap() {
            ServiceAddress::Proc(proc_addr) => proc_addr,
            other => panic!("expected a ProcAddr worker address, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_known_service_proc_bypasses_discovery_on_non_duplex_transport() {
        let id = ProcId::instance(Label::strip("service"));
        let non_duplex = ChannelAddr::from_zmq_url("quic://127.0.0.1:12345").unwrap();
        assert!(!non_duplex.transport().supports_duplex());
        let proc = hyperactor::Proc::builder()
            .shared_gateway(Gateway::isolated())
            .build()
            .unwrap();
        let client = proc.client("known_service");
        for addr in [ChannelAddr::Local(12345), non_duplex] {
            let known = ProcAddr::new(id.clone(), addr.into());
            let resolved = parse_service_address(&known.to_string())
                .unwrap()
                .resolve(&client)
                .await
                .unwrap();
            assert_eq!(resolved, known);
        }
    }

    #[test]
    fn test_bare_worker_address_is_discovered() {
        assert_eq!(
            parse_service_address("tcp://127.0.0.1:1234").unwrap(),
            ServiceAddress::Frontend(
                ChannelAddr::from_zmq_url("tcp://127.0.0.1:1234")
                    .unwrap()
                    .into()
            ),
            "a bare channel URL should be resolved by querying the worker"
        );
    }

    #[test]
    fn test_worker_address_preserves_nested_attachment_path() {
        let core = ChannelAddr::from_zmq_url("tcp://127.0.0.1:1234").unwrap();
        let rack = hyperactor::Uid::singleton(Label::strip("rack"));
        let worker = hyperactor::Uid::singleton(Label::strip("worker"));
        let location = Location::from(core).append_via(rack).append_via(worker);
        assert_eq!(
            parse_service_address(&location.to_string()).unwrap(),
            ServiceAddress::Frontend(location.clone()),
        );
        let known = ProcAddr::new(ProcId::instance(Label::strip("service")), location);
        assert_eq!(parse_proc_worker_address(&known.to_string()), known);
    }

    #[test]
    fn test_worker_address_rejects_source_route_syntax() {
        assert!(
            parse_service_address(r#"route:["tcp://127.0.0.1:1234","tcp://127.0.0.1:5678"]"#,)
                .is_err()
        );
    }

    #[test]
    fn test_worker_address_rejects_singleton_service_proc() {
        assert!(parse_service_address("service@tcp://127.0.0.1:1234").is_err());
        assert!(parse_service_proc_addr_for_serve("service@tcp://127.0.0.1:1234").is_err());
    }

    #[test]
    fn test_proc_worker_address_preserves_service_identity() {
        let service_proc_id = ProcId::instance(Label::strip("service"));
        let service_proc = ProcAddr::new(
            service_proc_id.clone(),
            ChannelAddr::from_zmq_url("tcp://127.0.0.1:1234")
                .unwrap()
                .into(),
        );

        let parsed = parse_proc_worker_address(&service_proc.to_string());

        assert_eq!(parsed, service_proc);
    }

    #[test]
    fn test_worker_address_disambiguates_proc_addr_from_channel_alias() {
        let alias = "tcp://127.0.0.1:1234@tcp://0.0.0.0:1234";
        let dial_addr = ChannelAddr::from_zmq_url("tcp://127.0.0.1:1234").unwrap();
        assert_eq!(
            parse_service_address(alias).unwrap(),
            ServiceAddress::Frontend(dial_addr.clone().into()),
            "a bare alias should be discovered at its dial address"
        );

        let service_proc_id = ProcId::instance(Label::strip("service"));
        let proc_address = format!("{service_proc_id}@{alias}");
        let parsed = parse_proc_worker_address(&proc_address);
        assert_eq!(parsed.id(), &service_proc_id);
        assert_eq!(parsed.addr(), &dial_addr);
    }

    #[test]
    fn test_proc_worker_address_preserves_via_and_canonicalizes_alias() {
        let service_proc_id = ProcId::instance(Label::strip("service"));
        let via_uid = hyperactor::Uid::Instance(0x71a, Some(Label::strip("via")));
        let alias = ChannelAddr::from_zmq_url("tcp://127.0.0.1:1234@tcp://0.0.0.0:1234").unwrap();
        let service_proc = ProcAddr::new(
            service_proc_id.clone(),
            Location::from(alias).with_via(via_uid.clone()),
        );

        let parsed = parse_proc_worker_address(&service_proc.to_string());
        let (parsed_via, inner) = parsed.location().as_via().unwrap();

        assert_eq!(parsed.id(), &service_proc_id);
        assert_eq!(parsed_via, &via_uid);
        assert_eq!(inner.addr().to_zmq_url(), "tcp://127.0.0.1:1234");
    }

    #[test]
    fn test_bare_serve_address_mints_fresh_service_identity() {
        let (first, _) = parse_service_proc_addr_for_serve("tcp://127.0.0.1:1234").unwrap();
        let (second, _) = parse_service_proc_addr_for_serve("tcp://127.0.0.1:1234").unwrap();

        assert!(first.uid().is_instance());
        assert_ne!(
            first.id(),
            second.id(),
            "workers started with the same bare address should get distinct identities"
        );
    }

    #[test]
    fn test_serve_worker_address_preserves_service_identity() {
        let service_proc_id = ProcId::instance(Label::strip("service"));
        let (service_proc, listener) =
            parse_service_proc_addr_for_serve(&format!("{service_proc_id}@tcp://127.0.0.1:1234"))
                .unwrap();

        assert_eq!(service_proc.id(), &service_proc_id);
        assert_eq!(service_proc.location().to_string(), "tcp://127.0.0.1:1234");
        assert!(listener.is_none());
    }

    /// A bound but deliberately not-yet-listening IPv4 socket, plus its address.
    fn bound_not_listening() -> (OwnedFd, SockaddrIn) {
        let sock = socket(
            AddressFamily::Inet,
            SockType::Stream,
            SockFlag::empty(),
            None,
        )
        .expect("test socket should be creatable");
        let wildcard = SockaddrIn::new(127, 0, 0, 1, 0);
        bind(sock.as_raw_fd(), &wildcard).expect("binding an ephemeral port should succeed");
        let bound = getsockname::<SockaddrIn>(sock.as_raw_fd()).expect("bound socket has a name");
        (sock, bound)
    }

    fn assert_listening(addr: &SockaddrIn, expected: bool) {
        // SO_ACCEPTCONN is unavailable on Darwin. Probe the listening state
        // through a real connection without polling the worker-loop future.
        let addr = std::net::SocketAddr::from((addr.ip(), addr.port()));
        let result = std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_secs(1));
        if expected {
            drop(result.expect("preparation must make the socket listen"));
        } else {
            assert!(
                result.is_err(),
                "the fixture must be bound but not listening"
            );
        }
    }

    /// What the kernel says when a fresh socket tries to take `addr`. A live
    /// listener holds it; a released one does not. The error is preserved so a
    /// caller can require the specific refusal rather than any failure.
    fn rebind_result(addr: &SockaddrIn) -> nix::Result<()> {
        let probe = socket(
            AddressFamily::Inet,
            SockType::Stream,
            SockFlag::empty(),
            None,
        )
        .expect("probe socket should be creatable");
        bind(probe.as_raw_fd(), addr)
    }

    /// A non-alias TCP `host:fdN` location transfers descriptor ownership while
    /// the worker-loop future is prepared, and that future holds the listener.
    ///
    /// The test exercises two spellings of this same path, each with its own
    /// freshly bound socket: a bare channel URL using a fresh instance id
    /// and an explicit `ProcId@location` using a generated instance id. The tls,
    /// metatls, quic, and metaquic schemes use the same `host:fdN` parser but are
    /// not exercised here. A TCP alias is different: its nested listener is
    /// discarded and closed during parsing rather than retained by the future.
    ///
    /// The address is the durable ownership witness. Rebinding is checked on
    /// both sides of the drop, because a rebind that succeeds afterwards proves
    /// nothing unless it fails while the future still owns the listener.
    #[test]
    fn prepare_worker_loop_retains_non_alias_tcp_fd_until_future_drop() {
        pyo3::Python::initialize();

        for build_address in [
            (&|fd| format!("tcp://127.0.0.1:fd{fd}")) as &dyn Fn(RawFd) -> String,
            &|fd| {
                format!(
                    "{}@tcp://127.0.0.1:fd{fd}",
                    ProcId::instance(Label::strip("service"))
                )
            },
        ] {
            let (sock, bound) = bound_not_listening();
            let observer = dup(sock.as_fd()).expect("duplicating for observation should succeed");
            assert_listening(&bound, false);

            // Ownership leaves `OwnedFd` tracking here: the number is all that
            // is passed, and worker-loop preparation adopts it.
            //
            // If preparation were to fail instead, this fixture cannot reclaim
            // the descriptor. Whether it is still open depends on where the
            // failure happened -- a parse failure leaves it untouched, while a
            // failure after the listener is built has already closed it -- and
            // the caller cannot tell those apart. Closing it here would risk a
            // double close, which in a shared test process could take out an
            // unrelated descriptor opened concurrently. Leaking one descriptor
            // in a test that is failing anyway is the safer of the two.
            let transferred = sock.into_raw_fd();
            let address = build_address(transferred);

            let future = prepare_worker_loop(&address, true)
                .expect("a valid descriptor address should prepare a worker loop");

            // SAFETY: `F_GETFD` only reads the flags of a descriptor number and
            // never closes it. A number that is not open is defined input here:
            // the call returns -1 and sets EBADF, which is exactly the outcome
            // this assertion rules out. Taking a `BorrowedFd` first would
            // instead assume the validity being tested.
            let flags = unsafe { libc::fcntl(transferred, libc::F_GETFD) };
            assert_ne!(
                flags, -1,
                "preparation must leave the transferred descriptor number open"
            );
            // Still open is not enough: the number could have been closed and
            // handed back out by another thread. Requiring it to name the same
            // socket rules that out.
            assert_eq!(
                getsockname::<SockaddrIn>(transferred)
                    .expect("a retained descriptor names its socket"),
                bound,
                "the retained descriptor must still be the socket that was handed over"
            );
            assert_listening(&bound, true);

            // The future must be the only owner left before the address can say
            // anything about what the future holds.
            drop(observer);
            assert_eq!(
                rebind_result(&bound),
                Err(Errno::EADDRINUSE),
                "the undriven future must still hold the listener"
            );

            // Keep the future unpolled so the rebind below isolates the
            // listener captured during preparation from anything
            // `host_for_attach()` would do.
            drop(future);

            // Deliberately not probing `transferred` here: once released, that
            // number may already belong to another thread's descriptor.
            assert_eq!(
                rebind_result(&bound),
                Ok(()),
                "dropping the undriven future must release the adopted listener"
            );
        }
    }

    /// An `fdN` on the bind side of a TCP alias is listened on during parsing,
    /// but the alias parser discards that listener before preparation returns.
    /// The returned future therefore retains no ownership of the bind socket.
    #[test]
    fn prepare_worker_loop_alias_fd_listens_and_closes_during_preparation() {
        pyo3::Python::initialize();

        let (sock, bound) = bound_not_listening();
        let observer = dup(sock.as_fd()).expect("duplicating for observation should succeed");
        assert_listening(&bound, false);

        let transferred = sock.into_raw_fd();
        let address = format!("tcp://127.0.0.1:4444@tcp://127.0.0.1:fd{transferred}");
        let future = prepare_worker_loop(&address, true)
            .expect("a valid alias descriptor address should prepare a worker loop");

        assert_listening(&bound, true);
        drop(observer);
        assert_eq!(
            rebind_result(&bound),
            Ok(()),
            "the returned future must not retain the alias bind listener"
        );

        // Keep the future unpolled: this test covers resources acquired during
        // alias parsing, not anything `host_for_attach()` does when the future
        // runs.
        drop(future);
    }

    /// A textual address failure and a descriptor-syntax failure are both
    /// raised during preparation, so no future is created. This says nothing
    /// about a numeric descriptor that is syntactically valid; that precondition
    /// belongs to the caller and is not exercised here.
    #[test]
    fn prepare_worker_loop_rejects_invalid_addresses_before_returning_future() {
        pyo3::Python::initialize();

        for (address, cause) in [
            (
                "tcp://127.0.0.1:fdnot-a-number",
                "invalid file descriptor number: fdnot-a-number",
            ),
            ("zzz://127.0.0.1:1234", "unsupported ZMQ scheme: zzz"),
        ] {
            monarch_with_gil_blocking(GilSite::Test, |py| {
                let error = match prepare_worker_loop(address, true) {
                    Ok(_) => panic!("{address} must not produce a future"),
                    Err(error) => error,
                };

                assert!(
                    error.get_type(py).is(PyValueError::type_object(py)),
                    "an address failure must be exactly ValueError"
                );
                let message = error.value(py).to_string();
                assert!(
                    message.contains(&format!("invalid worker address {address:?}")),
                    "the message must name the rejected address, got {message}"
                );
                assert!(
                    message.contains(cause),
                    "the message must retain the underlying cause, got {message}"
                );
                Ok::<_, PyErr>(())
            })
            .expect("assertions should not fail");
        }
    }

    #[test]
    fn test_invalid_worker_address_error_includes_valid_formats() {
        let error = parse_service_address("not an address").unwrap_err();
        let message = error.to_string();
        assert!(message.contains("invalid worker address \"not an address\""));
        assert!(message.contains("'tcp://host:4444'"));
        assert!(message.contains("service<gVQHWd9h6Km>@tcp://host:4444"));
    }
}
