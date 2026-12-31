/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! ## Bootstrap invariants (BS-*)
//!
//! - **BS-1 (locking):** Do not acquire other locks from inside
//!   `transition(...)`. The state lock is held for the duration of
//!   the transition; acquiring another lock risks deadlock.
//!
//! Connection setup and resource lifetime have their own RCH-* registry in
//! `reachability`; tags here identify the manager's part of that contract.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::env::VarError;
use std::fmt;
use std::fs::OpenOptions;
use std::future;
use std::io;
use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use anyhow::Context;
use async_trait::async_trait;
use base64::prelude::*;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream;
use humantime::format_duration;
use hyperactor::ActorAddr;
use hyperactor::ActorHandle;
use hyperactor::ActorRef;
use hyperactor::Client;
use hyperactor::Endpoint as _;
use hyperactor::Gateway;
use hyperactor::Label;
use hyperactor::ProcAddr;
use hyperactor::actor::ActorStatus;
use hyperactor::channel;
use hyperactor::channel::ChannelAddr;
use hyperactor::channel::ChannelError;
use hyperactor::channel::ChannelTransport;
use hyperactor::channel::Rx;
use hyperactor::channel::Tx;
use hyperactor::context;
use hyperactor::id::Uid;
use hyperactor::mailbox::IntoBoxedMailboxSender;
use hyperactor::mailbox::MailboxClient;
use hyperactor::proc::Proc;
use hyperactor_cast::cast_actor::CAST_ACTOR_NAME;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::attrs::Attrs;
use hyperactor_config::attrs::declare_attrs;
use hyperactor_config::global::override_or_global;
use serde::Deserialize;
use serde::Serialize;
use tempfile::TempDir;
use tokio::process::Command;
use tokio::sync::watch;
use tracing::Instrument;
use tracing::Level;
use typeuri::Named;

use crate::config::MESH_PROC_LAUNCHER_KIND;
use crate::host::BulkTerminate;
use crate::host::Host;
use crate::host::HostError;
use crate::host::HostShutdownHandles;
use crate::host::ProcHandle;
use crate::host::ProcManager;
use crate::host::ReadyError as HostReadyError;
use crate::host::SingleTerminate;
use crate::host::TerminateError;
use crate::host::TerminateSummary;
use crate::host::WaitError;
use crate::host_mesh::host_agent::AttachOffers;
use crate::host_mesh::host_agent::HOST_MESH_AGENT_ACTOR_NAME;
use crate::host_mesh::host_agent::HostAgent;
use crate::logging::OutputTarget;
use crate::logging::StreamFwder;
use crate::mesh_controller::proc_status_to_actor_status;
use crate::proc_agent::ProcAgent;
use crate::proc_launcher::LaunchOptions;
use crate::proc_launcher::NativeProcLauncher;
use crate::proc_launcher::ProcExitKind;
use crate::proc_launcher::ProcExitResult;
use crate::proc_launcher::ProcLauncher;
use crate::proc_launcher::ProcLauncherError;
use crate::proc_launcher::ProcReachability;
use crate::proc_launcher::StdioHandling;
#[cfg(target_os = "linux")]
use crate::proc_launcher::SystemdProcLauncher;
use crate::proc_launcher::format_process_name;
use crate::resource;

mod hybrid_vsock;
mod mailbox;
mod reachability;

#[cfg(test)]
use hybrid_vsock::HybridVsockProc;
#[cfg(test)]
use hybrid_vsock::ReleaseOutcome;
use reachability::ProcConnectionSetup;
use reachability::ProcResources;
use reachability::UnixServeAddr;

declare_attrs! {
    /// Enable forwarding child stdout/stderr over the mesh log
    /// channel.
    ///
    /// When `true` (default): child stdio is piped; [`StreamFwder`]
    /// mirrors output to the parent console and forwards bytes to the
    /// log channel so a `LogForwardActor` can receive them.
    ///
    /// When `false`: no channel forwarding occurs. Child stdio may
    /// still be piped if [`MESH_ENABLE_FILE_CAPTURE`] is `true` or
    /// [`MESH_TAIL_LOG_LINES`] > 0; otherwise the child inherits the
    /// parent stdio (no interception).
    ///
    /// This flag does not affect console mirroring: child output
    /// always reaches the parent console—either via inheritance (no
    /// piping) or via [`StreamFwder`] when piping is active.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_ENABLE_LOG_FORWARDING".to_string()),
        Some("enable_log_forwarding".to_string()),
    ))
    pub attr MESH_ENABLE_LOG_FORWARDING: bool = false;

    /// When `true`: if stdio is piped, each child's `StreamFwder`
    /// also forwards lines to a host-scoped `FileAppender` managed by
    /// the `BootstrapProcManager`. That appender creates exactly two
    /// files per manager instance—one for stdout and one for
    /// stderr—and **all** child processes' lines are multiplexed into
    /// those two files. This can be combined with
    /// [`MESH_ENABLE_LOG_FORWARDING`] ("stream+local").
    ///
    /// Notes:
    /// - The on-disk files are *aggregate*, not per-process.
    ///   Disambiguation is via the optional rank prefix (see
    ///   `PREFIX_WITH_RANK`), which `StreamFwder` prepends to lines
    ///   before writing.
    /// - On local runs, file capture is suppressed unless
    ///   `FORCE_FILE_LOG=true`. In that case `StreamFwder` still
    ///   runs, but the `FileAppender` may be `None` and no files are
    ///   written.
    /// - `MESH_TAIL_LOG_LINES` only controls the in-memory rotating
    ///   buffer used for peeking—independent of file capture.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_ENABLE_FILE_CAPTURE".to_string()),
        Some("enable_file_capture".to_string()),
    ))
    pub attr MESH_ENABLE_FILE_CAPTURE: bool = false;

    /// Maximum number of log lines retained in a proc's stderr/stdout
    /// tail buffer. Used by [`StreamFwder`] when wiring child
    /// pipes. Default: 100
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_TAIL_LOG_LINES".to_string()),
        Some("tail_log_lines".to_string()),
    ))
    pub attr MESH_TAIL_LOG_LINES: usize = 0;

    /// If enabled (default), bootstrap child processes install
    /// `PR_SET_PDEATHSIG(SIGKILL)` on Linux so they exit if the
    /// parent dies unexpectedly. On macOS, they install a parent-exit watcher.
    /// This is a **production safety net**
    /// against leaked children; tests usually disable it via
    /// `std::env::set_var("HYPERACTOR_MESH_BOOTSTRAP_ENABLE_PDEATHSIG",
    /// "false")`.
    ///
    /// Use the normal shutdown protocol to stop and clean up processes.
    /// Arming the parent-death signal is best effort and can be disabled.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_BOOTSTRAP_ENABLE_PDEATHSIG".to_string()),
        Some("mesh_bootstrap_enable_pdeathsig".to_string()),
    ))
    pub attr MESH_BOOTSTRAP_ENABLE_PDEATHSIG: bool = true;

    /// Maximum number of child terminations to run concurrently
    /// during bulk shutdown. Prevents unbounded spawning of
    /// termination tasks (which could otherwise spike CPU, I/O, or
    /// file descriptor load).
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_TERMINATE_CONCURRENCY".to_string()),
        Some("mesh_terminate_concurrency".to_string()),
    ))
    pub attr MESH_TERMINATE_CONCURRENCY: usize = 16;

    /// Per-child grace window for termination. When a shutdown is
    /// requested, the manager sends SIGTERM and waits this long for
    /// the child to exit before escalating to SIGKILL.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_TERMINATE_TIMEOUT".to_string()),
        Some("mesh_terminate_timeout".to_string()),
    ))
    pub attr MESH_TERMINATE_TIMEOUT: Duration = Duration::from_secs(10);

    /// Parent directory for the host's per-proc Unix sockets. When set,
    /// it is tried before `$XDG_RUNTIME_DIR`, the system tempdir
    /// (`$TMPDIR`), and `/tmp`. Set it when those are shared with other
    /// programs or too long for Unix socket paths (e.g. a batch scheduler's
    /// per-job `TMPDIR`). Empty (the default) means unset.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESH_SOCKET_DIR".to_string()),
        Some("socket_dir".to_string()),
    ))
    pub attr SOCKET_DIR: String = String::new();
}

pub const CLIENT_TRACE_ID_ENV: &str = "MONARCH_CLIENT_TRACE_ID";

/// A channel used by each process to receive its own stdout and stderr
/// Because stdout and stderr can only be obtained by the parent process,
/// they need to be streamed back to the process.
pub(crate) const BOOTSTRAP_LOG_CHANNEL: &str = "BOOTSTRAP_LOG_CHANNEL";

pub(crate) const BOOTSTRAP_MODE_ENV: &str = "HYPERACTOR_MESH_BOOTSTRAP_MODE";
pub(crate) const PROCESS_NAME_ENV: &str = "HYPERACTOR_PROCESS_NAME";

#[macro_export]
macro_rules! ok {
    ($expr:expr $(,)?) => {
        match $expr {
            Ok(value) => value,
            Err(e) => return ::anyhow::Error::from(e),
        }
    };
}

pub async fn halt<R>() -> R {
    future::pending::<()>().await;
    unreachable!()
}

/// A handle that waits for a host to finish shutting down.
///
/// Obtained from [`host`] or [`host_for_attach`]. Awaiting
/// [`HostShutdownHandle::stop_and_join`] blocks until the
/// [`ShutdownHost`](crate::host_mesh::host_agent::ShutdownHost)
/// handler sends back the client transport handles, stops and joins them,
/// and (if `exit_on_shutdown`) calls `process::exit`.
///
/// Note: [`DrainHost`](crate::host_mesh::host_agent::DrainHost)
/// does **not** trigger this handle — a drained host
/// keeps its mailbox server (and Unix socket) alive so new clients can
/// reconnect to the same address.
pub struct HostShutdownHandle {
    rx: tokio::sync::oneshot::Receiver<HostShutdownHandles>,
    exit_on_shutdown: bool,
}

/// A host whose children have drained but whose client transports are still serving.
///
/// Call [`stop_and_join`](Self::stop_and_join) after any final client-side
/// flushes to stop and join the transport servers.
pub struct DrainedHostShutdown {
    handles: Option<HostShutdownHandles>,
    exit_on_shutdown: bool,
}

impl HostShutdownHandle {
    /// Wait for the host to drain its children and release its client transports.
    ///
    /// The returned transports remain live until
    /// [`DrainedHostShutdown::stop_and_join`], so callers can perform final
    /// client-side flushes before teardown.
    pub async fn wait_for_drain(self) -> DrainedHostShutdown {
        DrainedHostShutdown {
            handles: self.rx.await.ok(),
            exit_on_shutdown: self.exit_on_shutdown,
        }
    }

    /// Wait for the host to drain, run `before_join` while its transports are
    /// still serving, and then stop and join the transport servers.
    pub async fn stop_and_join_after_drain(self, before_join: impl future::Future<Output = ()>) {
        let drained = self.wait_for_drain().await;
        before_join.await;
        drained.stop_and_join().await;
    }

    /// Wait for the host to finish shutting down, stop and join its transport
    /// servers, and optionally exit the process.
    pub async fn stop_and_join(self) {
        self.stop_and_join_after_drain(future::ready(())).await;
    }
}

impl DrainedHostShutdown {
    /// Stop and join the transport servers, then optionally exit the process.
    pub async fn stop_and_join(mut self) {
        if let Some(handles) = self.handles.take() {
            handles
                .stop_and_join("host shutdown: draining transport servers")
                .await;
        }
        if self.exit_on_shutdown {
            std::process::exit(0);
        }
    }
}

/// Bootstrap a host in this process using a caller-provided gateway.
///
/// The caller passes the [`Gateway`] in — typically [`Gateway::new`],
/// but it may have been pre-configured (e.g., via
/// [`Gateway::serve_via`] or `Gateway::attach` to connect to
/// another gateway) before this call. Host construction serves the
/// gateway's backend and frontend endpoints, so the host's
/// `system_proc`, `local_proc`, `HostAgent`, and handler ports
/// snapshot the frontend location when minted. Any preconfigured
/// `serve_via` session remains active as an outbound route and local
/// delivery location.
///
/// Returns `(host_mesh_agent, shutdown_handle)`:
///
/// - `host_mesh_agent` is the [`HostAgent`] actor handle. To obtain the
///   local proc, use `GetLocalProc` on this agent, then `GetProc` on the
///   returned proc mesh agent.
/// - `shutdown_handle` joins the host's accept loop and runs the
///   drain protocol; see [`HostShutdownHandle`].
pub async fn host(spec: HostSpec) -> anyhow::Result<(ActorHandle<HostAgent>, HostShutdownHandle)> {
    let (agent, shutdown, _) = start_host(spec, None).await?;
    Ok((agent, shutdown))
}

/// A host for [`host`] or [`host_for_attach`] to start in this process.
pub struct HostSpec {
    /// The service proc identity and direct host frontend listening
    /// address. The gateway remints the proc's final location after binding
    /// and optional `via` attachment; a source-routed input location is
    /// rejected.
    pub addr: ProcAddr,
    /// Optional bootstrap command to spawn procs, otherwise
    /// [`BootstrapCommand::current`].
    pub command: Option<BootstrapCommand>,
    /// Optional runtime config overlay.
    pub config: Option<Attrs>,
    /// If true, [`HostShutdownHandle::stop_and_join`] will call
    /// `process::exit` after draining.
    pub exit_on_shutdown: bool,
    /// When `Some`, it is used as the frontend listening socket instead of
    /// binding a new one.
    pub listener: Option<std::net::TcpListener>,
    /// The gateway this host will multiplex traffic through.
    pub gateway: Gateway,
    /// When `Some`, attach `gateway` to this remote duplex address with
    /// `serve_via` during bootstrap — after the local serves but before any
    /// ref is minted — so refs advertise the routable `Via` location (used
    /// by out-of-cluster clients).
    pub via: Option<ChannelAddr>,
}

impl HostSpec {
    /// A host at `addr` that multiplexes traffic through `gateway`, with no
    /// command, config overlay, listener or `via`, and that doesn't exit on
    /// shutdown.
    pub fn new(addr: ProcAddr, gateway: Gateway) -> Self {
        Self {
            addr,
            command: None,
            config: None,
            exit_on_shutdown: false,
            listener: None,
            gateway,
            via: None,
        }
    }
}

/// Handles returned by [`host_for_attach`] during worker startup.
/// The caller is `prepare_worker_loop` in
/// `monarch_hyperactor/src/bootstrap.rs`. It uses these handles to
/// offer the worker's agent and wait for host shutdown.
pub struct OfferedHost {
    /// Local handle the loop binds to get the actor reference it offers.
    pub agent: ActorHandle<HostAgent>,
    /// Lets the loop wait for the agent to finish shutting down, then
    /// stop and join the worker's transport servers.
    pub shutdown: HostShutdownHandle,
    /// Lets the loop post an offer of the agent's reference to the
    /// agent's mailbox (HM-5).
    pub offers: AttachOffers,
    /// Hyperactor client on the worker's service proc. The loop uses it
    /// as the sender for `accept` and opens the offer's result port on it.
    pub client: Client,
}

/// Bootstrap a host as [`host`] does, with its agent offered for attach.
///
/// The agent opens its rendezvous for
/// [`HostAttachProtocol`](crate::host_mesh::host_agent::HostAttachProtocol)
/// before handling any message. A client can attach once the caller posts an
/// offer through [`OfferedHost::offers`] (HM-5). A client calculates the agent's address
/// from the worker address it was given, so opening the rendezvous neither
/// checks nor publishes the agent's location. The worker loop is the caller.
pub async fn host_for_attach(spec: HostSpec) -> anyhow::Result<OfferedHost> {
    let (offers_tx, offers_rx) = tokio::sync::oneshot::channel();
    let (agent, shutdown, system_proc) = start_host(spec, Some(offers_tx)).await?;
    // In `Actor::init`, `HostAgent` creates the matching state and offer
    // handle. It keeps the state and sends `AttachOffers` back here for the
    // Rust worker loop to use when it calls `accept`.
    let offers = offers_rx
        .await
        .context("host agent did not open its attach rendezvous")?;
    Ok(OfferedHost {
        agent,
        shutdown,
        offers,
        client: system_proc.client("attach_server"),
    })
}

/// Start a host for [`host`] and [`host_for_attach`]. With `offers`, the
/// agent keeps its attach rendezvous open after `init` and sends its offer
/// handle there. Also returns the service proc.
async fn start_host(
    spec: HostSpec,
    offers: Option<tokio::sync::oneshot::Sender<AttachOffers>>,
) -> anyhow::Result<(ActorHandle<HostAgent>, HostShutdownHandle, Proc)> {
    let HostSpec {
        addr,
        command,
        config,
        exit_on_shutdown,
        listener,
        gateway,
        via,
    } = spec;

    if let Some(attrs) = config {
        hyperactor_config::global::set(hyperactor_config::global::Source::Runtime, attrs);
        tracing::debug!("bootstrap: installed Runtime config snapshot (Host)");
    } else {
        tracing::debug!("bootstrap: no config snapshot provided (Host)");
    }

    let command = match command {
        Some(command) => command,
        None => BootstrapCommand::current()?,
    };
    let manager = BootstrapProcManager::new(command, gateway.clone())?;

    let host = Host::new_with_gateway(manager, addr, listener, gateway, via).await?;
    let addr = host.addr().clone();

    // The ShutdownHost handler sends the active client transports back here
    // for draining. The frontend starts before HostAgent is spawned, and the
    // host address is published only after HostAgent binds its handler.
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<HostShutdownHandles>();

    // Spawned bound: the frontend already accepts connections, and a client
    // that knows this address may have sent to these singletons already.
    let system_proc = host.system_proc().clone();
    let agent = HostAgent::new_process(host, Some(shutdown_tx));
    let agent = match offers {
        Some(offers) => agent.offered(offers),
        None => agent,
    };
    let host_mesh_agent = system_proc.spawn_bound_with_uid(
        Uid::singleton(Label::new(HOST_MESH_AGENT_ACTOR_NAME).unwrap()),
        agent,
    )?;
    HostAgent::wait_initialized(&host_mesh_agent).await?;

    system_proc.spawn_bound_with_uid(
        Uid::singleton(Label::strip(CAST_ACTOR_NAME)),
        hyperactor_cast::cast_actor::CastActor::default(),
    )?;

    tracing::info!(
        "serving host at {}, agent: {}",
        addr,
        host_mesh_agent.bind::<HostAgent>()
    );

    Ok((
        host_mesh_agent,
        HostShutdownHandle {
            rx: shutdown_rx,
            exit_on_shutdown,
        },
        system_proc,
    ))
}

/// Bootstrap configures how a mesh process starts up.
///
/// Both `Proc` and `Host` variants may include an optional
/// configuration snapshot (`hyperactor_config::Attrs`). This
/// snapshot is serialized into the bootstrap payload and made
/// available to the child. Interpretation and application of that
/// snapshot is up to the child process; if omitted, the child falls
/// back to environment/default values.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Bootstrap {
    /// Bootstrap as a "v1" proc
    Proc {
        /// The ProcAddr of the proc to be bootstrapped.
        proc_id: ProcAddr,
        /// The backend address to which messages are forwarded.
        /// See [`crate::host`] for channel topology details.
        backend_addr: ChannelAddr,
        /// The callback address used to indicate successful spawning.
        callback_addr: ChannelAddr,
        /// Directory for storing proc socket files. Procs place their sockets
        /// in this directory, so that they can be looked up by other procs
        /// for direct transfer. `None` when the manager has no usable socket
        /// directory; the proc then reaches its siblings through the host.
        socket_dir_path: Option<PathBuf>,
        /// Optional config snapshot (`hyperactor_config::Attrs`)
        /// captured by the parent. If present, the child installs it
        /// as the `ClientOverride` layer so the parent's effective config
        /// takes precedence over Defaults.
        config: Option<Attrs>,
        /// The address the proc serves on and reports through the callback.
        /// When absent, the proc binds `local_proc_addr(socket_dir_path)`,
        /// which requires `socket_dir_path`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        serve_addr: Option<ChannelAddr>,
    },

    /// Bootstrap as a "v1" host bootstrap. This sets up a new `Host`,
    /// managed by a [`crate::host_mesh::host_agent::HostAgent`].
    Host {
        /// The service identity and address on which to serve the host.
        addr: ProcAddr,
        /// Callback used to publish host readiness after the [`HostAgent`] and
        /// cast actor are bound.
        callback_addr: ChannelAddr,
        /// If specified, use the provided command instead of
        /// [`BootstrapCommand::current`].
        command: Option<BootstrapCommand>,
        /// Optional config snapshot (`hyperactor_config::Attrs`)
        /// captured by the parent. If present, the child installs it
        /// as the `ClientOverride` layer so the parent's effective config
        /// takes precedence over Defaults.
        config: Option<Attrs>,
        /// If true, exit the process after handling a shutdown request.
        exit_on_shutdown: bool,
    },
}

/// Parent side of the host-bootstrap readiness callback.
pub struct HostBootstrapReady {
    host_addr: ChannelAddr,
    callback_addr: ChannelAddr,
    callback_rx: hyperactor::channel::ChannelRx<()>,
}

impl HostBootstrapReady {
    pub fn new(host_addr: ChannelAddr) -> Result<Self, ChannelError> {
        let (callback_addr, callback_rx) =
            channel::serve(ChannelAddr::any(ChannelTransport::Unix))?;
        Ok(Self {
            host_addr,
            callback_addr,
            callback_rx,
        })
    }

    pub fn callback_addr(&self) -> ChannelAddr {
        self.callback_addr.clone()
    }

    pub async fn wait(mut self) -> anyhow::Result<()> {
        let timeout = hyperactor_config::global::get(hyperactor::config::HOST_SPAWN_READY_TIMEOUT);
        if timeout.is_zero() {
            self.callback_rx.recv().await.with_context(|| {
                format!("host {} closed its bootstrap callback", self.host_addr)
            })?;
        } else {
            tokio::time::timeout(timeout, self.callback_rx.recv())
                .await
                .with_context(|| {
                    format!(
                        "host {} did not become ready within {:?}",
                        self.host_addr, timeout
                    )
                })?
                .with_context(|| {
                    format!("host {} closed its bootstrap callback", self.host_addr)
                })?;
        }
        Ok(())
    }
}

impl Bootstrap {
    /// Serialize the mode into a environment-variable-safe string by
    /// base64-encoding its JSON representation.
    #[allow(clippy::result_large_err)]
    pub(crate) fn to_env_safe_string(&self) -> crate::Result<String> {
        Ok(BASE64_STANDARD.encode(serde_json::to_string(&self)?))
    }

    /// Deserialize the mode from the representation returned by [`to_env_safe_string`].
    #[allow(clippy::result_large_err)]
    pub(crate) fn from_env_safe_string(str: &str) -> crate::Result<Self> {
        let data = BASE64_STANDARD.decode(str)?;
        let data = std::str::from_utf8(&data)?;
        Ok(serde_json::from_str(data)?)
    }

    /// Get a bootstrap configuration from the environment; returns `None`
    /// if the environment does not specify a boostrap config.
    pub fn get_from_env() -> anyhow::Result<Option<Self>> {
        match std::env::var("HYPERACTOR_MESH_BOOTSTRAP_MODE") {
            Ok(mode) => match Bootstrap::from_env_safe_string(&mode) {
                Ok(mode) => Ok(Some(mode)),
                Err(e) => {
                    Err(anyhow::Error::from(e).context("parsing HYPERACTOR_MESH_BOOTSTRAP_MODE"))
                }
            },
            Err(VarError::NotPresent) => Ok(None),
            Err(e) => Err(anyhow::Error::from(e).context("reading HYPERACTOR_MESH_BOOTSTRAP_MODE")),
        }
    }

    /// Inject this bootstrap configuration into the environment of the provided command.
    pub fn to_env(&self, cmd: &mut Command) {
        cmd.env(
            "HYPERACTOR_MESH_BOOTSTRAP_MODE",
            self.to_env_safe_string().unwrap(),
        );
    }

    /// Bootstrap this binary according to this configuration.
    /// This runs until all processes are ready to exit, or returns an error.
    /// The Ok value is the exit code that should be used.
    pub async fn bootstrap(self) -> anyhow::Result<i32> {
        tracing::info!(
            "bootstrapping mesh process: {}",
            serde_json::to_string(&self).unwrap()
        );

        if Debug::is_active() {
            let mut buf = Vec::new();
            writeln!(&mut buf, "bootstrapping {}:", std::process::id()).unwrap();
            #[cfg(unix)]
            writeln!(
                &mut buf,
                "\tparent pid: {}",
                std::os::unix::process::parent_id()
            )
            .unwrap();
            writeln!(
                &mut buf,
                "\tconfig: {}",
                serde_json::to_string(&self).unwrap()
            )
            .unwrap();
            match std::env::current_exe() {
                Ok(path) => writeln!(&mut buf, "\tcurrent_exe: {}", path.display()).unwrap(),
                Err(e) => writeln!(&mut buf, "\tcurrent_exe: error<{}>", e).unwrap(),
            }
            writeln!(&mut buf, "\targs:").unwrap();
            for arg in std::env::args() {
                writeln!(&mut buf, "\t\t{}", arg).unwrap();
            }
            writeln!(&mut buf, "\tenv:").unwrap();
            for (key, val) in std::env::vars() {
                writeln!(&mut buf, "\t\t{}={}", key, val).unwrap();
            }
            let _ = Debug.write(&buf);
            if let Ok(s) = std::str::from_utf8(&buf) {
                tracing::info!("{}", s);
            } else {
                tracing::info!("{:?}", buf);
            }
        }

        match self {
            Bootstrap::Proc {
                proc_id,
                backend_addr,
                callback_addr,
                socket_dir_path,
                config,
                serve_addr,
            } => {
                let entered = tracing::span!(
                    Level::INFO,
                    "proc_bootstrap",
                    %proc_id,
                    %backend_addr,
                    %callback_addr,
                    ?socket_dir_path,
                )
                .entered();
                if let Some(attrs) = config {
                    hyperactor_config::global::set(
                        hyperactor_config::global::Source::ClientOverride,
                        attrs,
                    );
                    tracing::debug!("bootstrap: installed ClientOverride config snapshot (Proc)");
                } else {
                    tracing::debug!("bootstrap: no config snapshot provided (Proc)");
                }

                if hyperactor_config::global::get(MESH_BOOTSTRAP_ENABLE_PDEATHSIG) {
                    // An extra safeguard alongside normal shutdown. Start
                    // the macOS watcher after exec, outside pre_exec.
                    #[cfg(target_os = "macos")]
                    install_parent_exit_watch().context("installing parent exit watcher")?;
                    #[cfg(not(target_os = "macos"))]
                    let _ = install_pdeathsig_kill();
                } else {
                    eprintln!("(bootstrap) PDEATHSIG disabled via config");
                }

                let local_addr = proc_id.addr().clone();
                let serve_addr =
                    proc_serve_addr(serve_addr, socket_dir_path.as_deref(), proc_id.id())?;

                // The following is a modified host::spawn_proc to support direct
                // dialing between spawned sibling procs: 1) we bind each proc to a
                // deterministic address in socket_dir_path; 2) we use LocalProcDialer
                // to dial those addresses directly.
                let proc_sender = mailbox::LocalProcDialer::new(
                    local_addr.clone(),
                    socket_dir_path,
                    MailboxClient::dial(backend_addr)?,
                );

                let proc = Proc::configured(proc_id.clone(), proc_sender.into_boxed());

                let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<i32>();
                let agent_handle = ProcAgent::boot_v1(proc.clone(), Some(shutdown_tx))
                    .map_err(|e| HostError::AgentSpawnFailure(proc_id, e))?;

                let span = entered.exit();

                // Finally serve the proc on the same transport as the backend address,
                // and call back.
                let (proc_addr, proc_rx) = channel::serve(serve_addr)?;
                let mailbox_handle =
                    hyperactor::mailbox::MailboxServer::serve(proc.clone(), proc_rx);
                channel::dial(callback_addr)?
                    .send((proc_addr, agent_handle.bind::<ProcAgent>()))
                    .instrument(span)
                    .await
                    .map_err(ChannelError::from)?;

                // Wait for the StopAll handler to signal the exit code, then
                // gracefully stop the mailbox server before exiting.
                let exit_code = shutdown_rx.await.unwrap_or(1);
                mailbox_handle.stop("process shutting down");
                let _ = mailbox_handle.await;
                tracing::info!("bootstrap shutting down with exit code {}", exit_code);
                // Don't exit the proc, return Ok so the parent function can decide
                // how to stop.
                Ok(exit_code)
            }
            Bootstrap::Host {
                addr,
                callback_addr,
                command,
                config,
                exit_on_shutdown,
            } => {
                let (_agent_handle, shutdown) = host(HostSpec {
                    command,
                    config,
                    exit_on_shutdown,
                    ..HostSpec::new(addr, Gateway::global().clone())
                })
                .await?;
                channel::dial(callback_addr)?
                    .send(())
                    .await
                    .map_err(ChannelError::from)?;
                shutdown.stop_and_join().await;
                halt().await
            }
        }
    }

    /// A variant of [`bootstrap`] that logs the error and exits the process
    /// if bootstrapping fails.
    pub async fn bootstrap_or_die(self) -> ! {
        let exit_code = match self.bootstrap().await {
            Ok(exit_code) => exit_code,
            Err(err) => {
                tracing::error!("failed to bootstrap mesh process: {}", err);
                1
            }
        };
        std::process::exit(exit_code);
    }
}

/// Install "kill me if parent dies" and close the race window.
pub fn install_pdeathsig_kill() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `getppid()` is a simple libc syscall returning the
        // parent PID; it has no side effects and does not touch memory.
        let ppid_before = unsafe { libc::getppid() };

        // SAFETY: Calling into libc; does not dereference memory, just
        // asks the kernel to deliver SIGKILL on parent death.
        let rc = unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL as libc::c_int) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }

        // Race-close: if the parent died between our exec and prctl(),
        // we won't get a signal, so detect that and exit now.
        //
        // If the parent PID changed, the parent has died and we've been
        // reparented. Note: We cannot assume ppid == 1 means the parent
        // died, as in container environments (e.g., Kubernetes) the parent
        // may legitimately run as PID 1.
        // SAFETY: `getppid()` is a simple libc syscall returning the
        // parent PID; it has no side effects and does not touch memory.
        let ppid_after = unsafe { libc::getppid() };
        if ppid_before != ppid_after {
            std::process::exit(0);
        }
    }
    Ok(())
}

/// macOS has no PR_SET_PDEATHSIG. Watch the hosting process from a fresh
/// bootstrap process, independently of its async runtime and orphan reaper.
#[cfg(target_os = "macos")]
fn install_parent_exit_watch() -> io::Result<()> {
    // SAFETY: getppid has no arguments or side effects.
    let parent = unsafe { libc::getppid() };
    // Managed procs are spawned by a host, never by launchd. A parent of 1
    // means the host died before bootstrap could install the watcher.
    if parent == 1 {
        // SAFETY: `_exit` accepts any status and can be called from any thread.
        // It never returns or runs Rust destructors or `atexit` handlers; skipping
        // cleanup is intentional once the hosting process has exited.
        unsafe { libc::_exit(0) };
    }
    std::thread::Builder::new()
        .name("monarch-parent-watch".to_string())
        .spawn(move || {
            loop {
                // Reparenting means the original host exited.
                // SAFETY: `getppid` has no arguments or side effects.
                if unsafe { libc::getppid() } != parent {
                    // SAFETY: `_exit` accepts any status and can be called from any thread.
                    // It never returns or runs Rust destructors or `atexit` handlers; skipping
                    // cleanup is intentional once the hosting process has exited.
                    unsafe { libc::_exit(0) };
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        })?;
    Ok(())
}

/// Represents the lifecycle state of a **proc as hosted in an OS
/// process** managed by `BootstrapProcManager`.
///
/// Note: This type is deliberately distinct from `ProcState` and
/// `ProcStopReason` (see `alloc.rs`). Those types model allocator
/// *events* - e.g. "a proc was Created/Running/Stopped" - and are
/// consumed from an event stream during allocation. By contrast,
/// [`ProcStatus`] is a **live, queryable view**: it reflects the
/// current observed status of a running proc, as seen through the
/// [`BootstrapProcHandle`] API (stop, kill, status).
///
/// In short:
/// - `ProcState`/`ProcStopReason`: historical / event-driven model
/// - `ProcStatus`: immediate status surface for lifecycle control
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ProcStatus {
    /// The OS process has been spawned but is not yet fully running.
    /// (Process-level: child handle exists, no confirmation yet.)
    Starting,
    /// The OS process is alive and considered running.
    /// (Proc-level: bootstrap may still be running.)
    Running { started_at: SystemTime },
    /// Ready means bootstrap has completed and the proc is serving.
    /// (Proc-level: bootstrap completed.)
    Ready {
        started_at: SystemTime,
        addr: ChannelAddr,
        agent: ActorRef<ProcAgent>,
    },
    /// A stop has been requested (SIGTERM, graceful shutdown, etc.),
    /// but the OS process has not yet fully exited. (Proc-level:
    /// shutdown in progress; Process-level: still running.)
    Stopping { started_at: SystemTime },
    /// The process exited with a normal exit code. (Process-level:
    /// exit observed.)
    Stopped {
        exit_code: i32,
        stderr_tail: Vec<String>,
    },
    /// The process was killed by a signal (e.g. SIGKILL).
    /// (Process-level: abnormal termination.)
    Killed {
        signal: i32,
        core_dumped: bool,
        stderr_tail: Vec<String>,
    },
    /// The proc or its process failed for some other reason
    /// (bootstrap error, unexpected condition, etc.). (Both levels:
    /// catch-all failure.)
    Failed { reason: String },
}

impl ProcStatus {
    /// Returns `true` if the proc is in a terminal (exited) state:
    /// [`ProcStatus::Stopped`], [`ProcStatus::Killed`], or
    /// [`ProcStatus::Failed`].
    #[inline]
    pub fn is_exit(&self) -> bool {
        matches!(
            self,
            ProcStatus::Stopped { .. } | ProcStatus::Killed { .. } | ProcStatus::Failed { .. }
        )
    }
}

impl std::fmt::Display for ProcStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProcStatus::Starting => write!(f, "Starting"),
            ProcStatus::Running { started_at } => {
                let uptime = started_at
                    .elapsed()
                    .map(|d| format!(" up {}", format_duration(d)))
                    .unwrap_or_default();
                write!(f, "Running{uptime}")
            }
            ProcStatus::Ready {
                started_at, addr, ..
            } => {
                let uptime = started_at
                    .elapsed()
                    .map(|d| format!(" up {}", format_duration(d)))
                    .unwrap_or_default();
                write!(f, "Ready at {addr}{uptime}")
            }
            ProcStatus::Stopping { started_at } => {
                let uptime = started_at
                    .elapsed()
                    .map(|d| format!(" up {}", format_duration(d)))
                    .unwrap_or_default();
                write!(f, "Stopping{uptime}")
            }
            ProcStatus::Stopped { exit_code, .. } => write!(f, "Stopped(exit={exit_code})"),
            ProcStatus::Killed {
                signal,
                core_dumped,
                ..
            } => {
                if *core_dumped {
                    write!(f, "Killed(sig={signal}, core)")
                } else {
                    write!(f, "Killed(sig={signal})")
                }
            }
            ProcStatus::Failed { reason } => write!(f, "Failed({reason})"),
        }
    }
}

/// Error returned by [`BootstrapProcHandle::ready`].
#[derive(Debug, Clone)]
pub enum ReadyError {
    /// The proc reached a terminal state before `Ready`.
    Terminal(ProcStatus),
    /// The internal watch channel closed unexpectedly.
    ChannelClosed,
}

impl std::fmt::Display for ReadyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadyError::Terminal(st) => write!(f, "proc terminated before running: {st:?}"),
            ReadyError::ChannelClosed => write!(f, "status channel closed"),
        }
    }
}
impl std::error::Error for ReadyError {}

/// A handle to a proc launched by [`BootstrapProcManager`].
///
/// `BootstrapProcHandle` is a lightweight supervisor for an external
/// process: it tracks and broadcasts lifecycle state, and exposes a
/// small control/observation surface. While it may temporarily hold a
/// `tokio::process::Child` (shared behind a mutex) so the exit
/// monitor can `wait()` it, it is **not** the unique owner of the OS
/// process, and dropping a `BootstrapProcHandle` does not by itself
/// terminate the process.
///
/// What it pairs together:
/// - the **logical proc identity** (`ProcAddr`)
/// - the **live status surface** ([`ProcStatus`]), available both as
///   a synchronous snapshot (`status()`) and as an async stream via a
///   `tokio::sync::watch` channel (`watch()` / `changed()`)
///
/// Responsibilities:
/// - Retain the child handle only until the exit monitor claims it,
///   so the OS process can be awaited and its terminal status
///   recorded.
/// - Hold stdout/stderr tailers until the exit monitor takes them,
///   then join to recover buffered output for diagnostics.
/// - Update status via the `mark_*` transitions and broadcast changes
///   over the watch channel so tasks can `await` lifecycle
///   transitions without polling.
/// - Provide the foundation for higher-level APIs like `wait()`
///   (await terminal) and, later, `terminate()` / `kill()`.
///
/// Notes:
/// - Manager-level cleanup happens in
///   [`BootstrapProcManager::drop`](Drop::drop):
///   it SIGKILLs any still-recorded PIDs; we do not rely on
///   `Child::kill_on_drop`.
///
/// Relationship to types:
/// - [`ProcStatus`]: live status surface, updated by this handle.
/// - `ProcState`/`ProcStopReason` (in `alloc.rs`):
///   allocator-facing, historical event log; not directly updated by
///   this type.
#[derive(Clone)]
pub struct BootstrapProcHandle {
    /// Logical identity of the proc in the mesh.
    proc_id: ProcAddr,

    /// Live lifecycle snapshot (see [`ProcStatus`]). Kept in a mutex
    /// so [`BootstrapProcHandle::status`] can return a synchronous
    /// copy. All mutations now flow through
    /// [`BootstrapProcHandle::transition`], which updates this field
    /// under the lock and then broadcasts on the watch channel.
    status: Arc<std::sync::Mutex<ProcStatus>>,

    /// Launcher used to terminate/kill the proc. The launcher owns
    /// the actual OS child handle and PID tracking.
    ///
    /// We hold a `Weak` reference so that when `BootstrapProcManager`
    /// drops, the launcher's `Arc` refcount reaches zero and its `Drop`
    /// runs, cleaning up any remaining child processes. If the manager
    /// is gone when we try to terminate/kill, we treat it as a no-op
    /// (the proc is being killed by the launcher's Drop anyway).
    launcher: Weak<dyn ProcLauncher>,

    /// Stdout monitor for this proc. Created with `StreamFwder::start`, it
    /// forwards output to a log channel and keeps a bounded ring buffer.
    /// Transferred to the exit monitor, which joins it after `wait()`
    /// to recover buffered lines.
    stdout_fwder: Arc<std::sync::Mutex<Option<StreamFwder>>>,

    /// Stderr monitor for this proc. Same behavior as `stdout_fwder`
    /// but for stderr (used for exit-reason enrichment).
    stderr_fwder: Arc<std::sync::Mutex<Option<StreamFwder>>>,

    /// Watch sender for status transitions. Every `mark_*` goes
    /// through [`BootstrapProcHandle::transition`], which updates the
    /// snapshot under the lock and then `send`s the new
    /// [`ProcStatus`].
    tx: tokio::sync::watch::Sender<ProcStatus>,

    /// Watch receiver seed. `watch()` clones this so callers can
    /// `borrow()` the current status and `changed().await` future
    /// transitions independently.
    rx: tokio::sync::watch::Receiver<ProcStatus>,

    /// Ordering of the host's stop request and the launcher's exit
    /// observation, independent of delayed status publication.
    exit_timing: Arc<Mutex<ExitTiming>>,
}

/// Stop/exit ordering becomes immutable once the exit is observed.
enum ExitTiming {
    Pending {
        host_stop_started_at: Option<Instant>,
    },
    Observed {
        host_stop_begun: bool,
    },
}

impl fmt::Debug for BootstrapProcHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let status = self.status.lock().expect("status mutex poisoned").clone();
        f.debug_struct("BootstrapProcHandle")
            .field("proc_id", &self.proc_id)
            .field("status", &status)
            .field("launcher", &"<dyn ProcLauncher>")
            .field("tx", &"<watch::Sender>")
            .field("rx", &"<watch::Receiver>")
            // Intentionally skip stdout_tailer / stderr_tailer (not
            // Debug).
            .finish()
    }
}

// See BS-1 in module doc.
impl BootstrapProcHandle {
    /// Construct a new [`BootstrapProcHandle`] for a freshly spawned
    /// OS process hosting a proc.
    ///
    /// - Initializes the status to [`ProcStatus::Starting`] since the
    ///   child process has been created but not yet confirmed running.
    /// - Stores the launcher reference for terminate/kill delegation.
    ///
    /// This is the canonical entry point used by
    /// `BootstrapProcManager` when it launches a proc into a new
    /// process.
    pub(crate) fn new(proc_id: ProcAddr, launcher: Weak<dyn ProcLauncher>) -> Self {
        let (tx, rx) = watch::channel(ProcStatus::Starting);
        Self {
            proc_id,
            status: Arc::new(std::sync::Mutex::new(ProcStatus::Starting)),
            launcher,
            stdout_fwder: Arc::new(std::sync::Mutex::new(None)),
            stderr_fwder: Arc::new(std::sync::Mutex::new(None)),
            tx,
            rx,
            exit_timing: Arc::new(Mutex::new(ExitTiming::Pending {
                host_stop_started_at: None,
            })),
        }
    }

    /// Return the logical proc address in the mesh.
    #[inline]
    pub fn proc_addr(&self) -> &ProcAddr {
        &self.proc_id
    }

    /// Create a new subscription to this proc's status stream.
    ///
    /// Each call returns a fresh [`watch::Receiver`] tied to this
    /// handle's internal [`ProcStatus`] channel. The receiver can be
    /// awaited on (`rx.changed().await`) to observe lifecycle
    /// transitions as they occur.
    ///
    /// Notes:
    /// - Multiple subscribers can exist simultaneously; each sees
    ///   every status update in order.
    /// - Use [`BootstrapProcHandle::status`] for a one-off snapshot;
    ///   use `watch()` when you need to await changes over time.
    #[inline]
    pub fn watch(&self) -> tokio::sync::watch::Receiver<ProcStatus> {
        self.rx.clone()
    }

    /// Wait until this proc's status changes.
    ///
    /// This is a convenience wrapper around
    /// [`watch::Receiver::changed`]: it subscribes internally via
    /// [`BootstrapProcHandle::watch`] and awaits the next transition.
    /// If no subscribers exist or the channel is closed, this returns
    /// without error.
    ///
    /// Typical usage:
    /// ```ignore
    /// handle.changed().await;
    /// match handle.status() {
    ///     ProcStatus::Running { .. } => { /* now running */ }
    ///     ProcStatus::Stopped { .. } => { /* exited */ }
    ///     _ => {}
    /// }
    /// ```
    #[inline]
    pub async fn changed(&self) {
        let _ = self.watch().changed().await;
    }

    /// Return a snapshot of the current [`ProcStatus`] for this proc.
    ///
    /// This is a *live view* of the lifecycle state as tracked by
    /// [`BootstrapProcManager`]. It reflects what is currently known
    /// about the underlying OS process (e.g., `Starting`, `Running`,
    /// `Stopping`, etc.).
    ///
    /// Internally this reads the mutex-guarded status. Use this when
    /// you just need a synchronous snapshot; use
    /// [`BootstrapProcHandle::watch`] or
    /// [`BootstrapProcHandle::changed`] if you want to await
    /// transitions asynchronously.
    #[must_use]
    pub fn status(&self) -> ProcStatus {
        // Source of truth for now is the mutex. We broadcast via
        // `watch` in `transition`, but callers that want a
        // synchronous snapshot should read the guarded value.
        self.status.lock().expect("status mutex poisoned").clone()
    }

    /// Atomically apply a state transition while holding the status
    /// lock, and send the updated value on the watch channel **while
    /// still holding the lock**. This guarantees the mutex state and
    /// the broadcast value stay in sync and avoids reordering between
    /// concurrent transitions.
    fn transition<F>(&self, f: F) -> bool
    where
        F: FnOnce(&mut ProcStatus) -> bool,
    {
        let mut guard = self.status.lock().expect("status mutex poisoned");
        let _before = guard.clone();
        let changed = f(&mut guard);
        if changed {
            // Publish while still holding the lock to preserve order.
            let _ = self.tx.send(guard.clone());
        }
        changed
    }

    /// Transition this proc into the [`ProcStatus::Running`] state.
    ///
    /// Called internally once the child OS process has been spawned.
    /// Records the `started_at` timestamp so that callers can query it
    /// later via [`BootstrapProcHandle::status`].
    ///
    /// This is a best-effort marker: it reflects that the process
    /// exists at the OS level, but does not guarantee that the proc
    /// has completed bootstrap or is fully ready.
    pub(crate) fn mark_running(&self, started_at: SystemTime) -> bool {
        self.transition(|st| match *st {
            ProcStatus::Starting => {
                *st = ProcStatus::Running { started_at };
                true
            }
            _ => {
                tracing::warn!(
                    "illegal transition: {:?} -> Running; leaving status unchanged",
                    *st
                );
                false
            }
        })
    }

    /// Attempt to transition this proc into the [`ProcStatus::Ready`]
    /// state.
    ///
    /// This records the listening address and agent once the proc has
    /// successfully started and is ready to serve. The `started_at`
    /// timestamp is derived from the current `Running` state.
    ///
    /// Returns `true` if the transition succeeded (from `Starting` or
    /// `Running`), or `false` if the current state did not allow
    /// moving to `Ready`. In the latter case the state is left
    /// unchanged and a warning is logged.
    pub(crate) fn mark_ready(&self, addr: ChannelAddr, agent: ActorRef<ProcAgent>) -> bool {
        tracing::info!(proc_id = %self.proc_id, %addr, "{} ready at {}", self.proc_id, addr);
        self.transition(|st| match st {
            ProcStatus::Starting => {
                // Unexpected: we should be Running before Ready, but
                // handle gracefully with current time.
                *st = ProcStatus::Ready {
                    started_at: std::time::SystemTime::now(),
                    addr,
                    agent,
                };
                true
            }
            ProcStatus::Running { started_at } => {
                let started_at = *started_at;
                *st = ProcStatus::Ready {
                    started_at,
                    addr,
                    agent,
                };
                true
            }
            _ => {
                // RCH-7: a late readiness report cannot revive a terminal proc.
                tracing::warn!(
                    "illegal transition: {:?} -> Ready; leaving status unchanged",
                    st
                );
                false
            }
        })
    }

    /// Record that the host is beginning to stop or kill the proc. Call it
    /// just before the host acts on the proc. An exit observed after this
    /// point reads as a clean stop in [`ProcHandle::terminal_actor_status`].
    /// An exit observed before it is a failure, even if its notification or
    /// log cleanup delays publication of the terminal status.
    fn record_host_stop(&self) {
        let mut timing = self.exit_timing.lock().expect("exit timing mutex poisoned");
        if let ExitTiming::Pending {
            host_stop_started_at,
        } = &mut *timing
        {
            host_stop_started_at.get_or_insert_with(Instant::now);
        }
    }

    /// Latch stop/exit ordering using the launcher's observation time.
    fn record_exit(&self, observed_at: Instant) {
        let mut timing = self.exit_timing.lock().expect("exit timing mutex poisoned");
        if let ExitTiming::Pending {
            host_stop_started_at,
        } = *timing
        {
            // Receiving the notification or finishing log cleanup can lag
            // the exit. Comparing observation times preserves a failure
            // even if the host began stopping during that delay. This orders
            // host observations, not the exact instant the OS process died.
            *timing = ExitTiming::Observed {
                host_stop_begun: host_stop_started_at.is_some_and(|start| start < observed_at),
            };
        }
    }

    /// Record that a stop has been requested for the proc (e.g. a
    /// graceful shutdown via SIGTERM), but the underlying process has
    /// not yet fully exited.
    pub(crate) fn mark_stopping(&self) -> bool {
        let now = std::time::SystemTime::now();

        self.transition(|st| match *st {
            ProcStatus::Running { started_at } => {
                *st = ProcStatus::Stopping { started_at };
                true
            }
            ProcStatus::Ready { started_at, .. } => {
                *st = ProcStatus::Stopping { started_at };
                true
            }
            ProcStatus::Starting => {
                *st = ProcStatus::Stopping { started_at: now };
                true
            }
            _ => false,
        })
    }

    /// Record that the process has exited normally with the given
    /// exit code.
    pub(crate) fn mark_stopped(&self, exit_code: i32, stderr_tail: Vec<String>) -> bool {
        self.record_exit(Instant::now());
        self.transition(|st| match *st {
            ProcStatus::Starting
            | ProcStatus::Running { .. }
            | ProcStatus::Ready { .. }
            | ProcStatus::Stopping { .. } => {
                *st = ProcStatus::Stopped {
                    exit_code,
                    stderr_tail,
                };
                true
            }
            _ => {
                tracing::warn!(
                    "illegal transition: {:?} -> Stopped; leaving status unchanged",
                    *st
                );
                false
            }
        })
    }

    /// Record that the process was killed by the given signal (e.g.
    /// SIGKILL, SIGTERM).
    pub(crate) fn mark_killed(
        &self,
        signal: i32,
        core_dumped: bool,
        stderr_tail: Vec<String>,
    ) -> bool {
        self.record_exit(Instant::now());
        self.transition(|st| match *st {
            ProcStatus::Starting
            | ProcStatus::Running { .. }
            | ProcStatus::Ready { .. }
            | ProcStatus::Stopping { .. } => {
                *st = ProcStatus::Killed {
                    signal,
                    core_dumped,
                    stderr_tail,
                };
                true
            }
            _ => {
                tracing::warn!(
                    "illegal transition: {:?} -> Killed; leaving status unchanged",
                    *st
                );
                false
            }
        })
    }

    /// Record that the proc or its process failed for an unexpected
    /// reason (bootstrap error, spawn failure, etc.).
    pub(crate) fn mark_failed<S: Into<String>>(&self, reason: S) -> bool {
        self.record_exit(Instant::now());
        self.transition(|st| match *st {
            ProcStatus::Starting
            | ProcStatus::Running { .. }
            | ProcStatus::Ready { .. }
            | ProcStatus::Stopping { .. } => {
                *st = ProcStatus::Failed {
                    reason: reason.into(),
                };
                true
            }
            _ => {
                tracing::warn!(
                    "illegal transition: {:?} -> Failed; leaving status unchanged",
                    *st
                );
                false
            }
        })
    }

    /// Wait until the proc has reached a terminal state and return
    /// it.
    ///
    /// Terminal means [`ProcStatus::Stopped`],
    /// [`ProcStatus::Killed`], or [`ProcStatus::Failed`]. If the
    /// current status is already terminal, returns immediately.
    ///
    /// Non-consuming: `BootstrapProcHandle` is a supervisor, not the
    /// owner of the OS process, so you can call `wait()` from
    /// multiple tasks concurrently.
    ///
    /// Implementation detail: listens on this handle's `watch`
    /// channel. It snapshots the current status, and if not terminal
    /// awaits the next change. If the channel closes unexpectedly,
    /// returns the last observed status.
    ///
    /// Mirrors `tokio::process::Child::wait()`, but yields the
    /// higher-level [`ProcStatus`] instead of an `ExitStatus`.
    #[must_use]
    pub async fn wait_inner(&self) -> ProcStatus {
        let mut rx = self.watch();
        loop {
            let st = rx.borrow().clone();
            if st.is_exit() {
                return st;
            }
            // If the channel closes, return the last observed value.
            if rx.changed().await.is_err() {
                return st;
            }
        }
    }

    /// Wait until the proc reaches the [`ProcStatus::Ready`] state.
    ///
    /// If the proc hits a terminal state ([`ProcStatus::Stopped`],
    /// [`ProcStatus::Killed`], or [`ProcStatus::Failed`]) before ever
    /// becoming `Ready`, this returns
    /// `Err(ReadyError::Terminal(status))`. If the internal watch
    /// channel closes unexpectedly, this returns
    /// `Err(ReadyError::ChannelClosed)`. Otherwise it returns
    /// `Ok(())` when `Ready` is first observed.
    ///
    /// Non-consuming: `BootstrapProcHandle` is a supervisor, not the
    /// owner; multiple tasks may await `ready()` concurrently.
    /// `Stopping` is not treated as terminal here; we continue
    /// waiting until `Ready` or a terminal state is seen.
    ///
    /// Companion to [`BootstrapProcHandle::wait_inner`]:
    /// `wait_inner()` resolves on exit; `ready_inner()` resolves on
    /// startup.
    pub async fn ready_inner(&self) -> Result<(), ReadyError> {
        let mut rx = self.watch();
        loop {
            let st = rx.borrow().clone();
            match &st {
                ProcStatus::Ready { .. } => return Ok(()),
                s if s.is_exit() => return Err(ReadyError::Terminal(st)),
                _non_terminal => {
                    if rx.changed().await.is_err() {
                        return Err(ReadyError::ChannelClosed);
                    }
                }
            }
        }
    }

    pub fn set_stream_monitors(&self, out: Option<StreamFwder>, err: Option<StreamFwder>) {
        *self
            .stdout_fwder
            .lock()
            .expect("stdout_tailer mutex poisoned") = out;
        *self
            .stderr_fwder
            .lock()
            .expect("stderr_tailer mutex poisoned") = err;
    }

    fn take_stream_monitors(&self) -> (Option<StreamFwder>, Option<StreamFwder>) {
        let out = self
            .stdout_fwder
            .lock()
            .expect("stdout_tailer mutex poisoned")
            .take();
        let err = self
            .stderr_fwder
            .lock()
            .expect("stderr_tailer mutex poisoned")
            .take();
        (out, err)
    }

    /// Wait for the proc to exit, escalating to launcher terminate/kill
    /// if it doesn't exit within `timeout`.
    ///
    /// This is a fire-and-forget helper: it assumes a stop signal has
    /// already been sent. It waits for exit, then escalates through
    /// terminate and kill if needed.
    pub(crate) async fn wait_or_brutally_kill(&self, timeout: Duration) {
        match tokio::time::timeout(timeout, self.wait_inner()).await {
            Ok(st) if st.is_exit() => return,
            _ => {}
        }

        let _ = self.mark_stopping();

        if let Some(launcher) = self.launcher.upgrade() {
            let ref_proc_id: ProcAddr = self.proc_id.clone();
            if let Err(e) = launcher.terminate(&ref_proc_id, timeout).await {
                tracing::warn!(
                    proc_id = %self.proc_id,
                    error = %e,
                    "wait_or_brutally_kill: launcher terminate failed, trying kill"
                );
                let _ = launcher.kill(&ref_proc_id).await;
            }
        }

        let _ = self.wait_inner().await;
    }

    /// Sends a StopAll message to the ProcAgent, which should exit the process.
    /// Waits for the successful state change of the process. If the process
    /// doesn't reach a terminal state, returns Err.
    async fn send_stop_all(
        &self,
        cx: &impl context::Actor,
        agent: ActorRef<ProcAgent>,
        timeout: Duration,
        reason: &str,
    ) -> anyhow::Result<ProcStatus> {
        // For all of the messages and replies in this function:
        // if the proc is already dead, then the message will be undeliverable,
        // which should be ignored.
        // If this message isn't deliverable to the agent, the process may have
        // stopped already. No need to produce any errors, just continue with
        // killing the process.
        let mut agent_port = agent.port();
        agent_port.return_undeliverable(false);
        agent_port.post(
            cx,
            resource::StopAll {
                reason: reason.to_string(),
            },
        );
        // The agent handling Stop should exit the process, if it doesn't within
        // the time window, we escalate to SIGTERM.
        match tokio::time::timeout(timeout, self.wait()).await {
            Ok(Ok(st)) => Ok(st),
            Ok(Err(e)) => Err(anyhow::anyhow!("agent did not exit the process: {:?}", e)),
            Err(_) => Err(anyhow::anyhow!("agent did not exit the process in time")),
        }
    }
}

#[async_trait]
impl ProcHandle for BootstrapProcHandle {
    type Agent = ProcAgent;
    type TerminalStatus = ProcStatus;

    #[inline]
    fn proc_addr(&self) -> &ProcAddr {
        &self.proc_id
    }

    #[inline]
    fn addr(&self) -> Option<ChannelAddr> {
        match &*self.status.lock().expect("status mutex poisoned") {
            ProcStatus::Ready { addr, .. } => Some(addr.clone()),
            _ => None,
        }
    }

    #[inline]
    fn agent_ref(&self) -> Option<ActorRef<Self::Agent>> {
        match &*self.status.lock().expect("status mutex poisoned") {
            ProcStatus::Ready { agent, .. } => Some(agent.clone()),
            _ => None,
        }
    }

    /// Wait until this proc first reaches the [`ProcStatus::Ready`]
    /// state.
    ///
    /// Returns `Ok(())` once `Ready` is observed.
    ///
    /// If the proc transitions directly to a terminal state before
    /// becoming `Ready`, returns `Err(ReadyError::Terminal(status))`.
    ///
    /// If the internal status watch closes unexpectedly before
    /// `Ready` is observed, returns `Err(ReadyError::ChannelClosed)`.
    async fn ready(&self) -> Result<(), HostReadyError<Self::TerminalStatus>> {
        match self.ready_inner().await {
            Ok(()) => Ok(()),
            Err(ReadyError::Terminal(status)) => Err(HostReadyError::Terminal(status)),
            Err(ReadyError::ChannelClosed) => Err(HostReadyError::ChannelClosed),
        }
    }

    /// Wait until this proc reaches a terminal [`ProcStatus`].
    ///
    /// Returns `Ok(status)` when a terminal state is observed
    /// (`Stopped`, `Killed`, or `Failed`).
    ///
    /// If the internal status watch closes before any terminal state
    /// is seen, returns `Err(WaitError::ChannelClosed)`.
    async fn wait(&self) -> Result<Self::TerminalStatus, WaitError> {
        let status = self.wait_inner().await;
        if status.is_exit() {
            Ok(status)
        } else {
            Err(WaitError::ChannelClosed)
        }
    }

    /// Attempt to terminate the underlying OS process.
    ///
    /// This drives **process-level** teardown only:
    /// - First attempts graceful shutdown via `ProcAgent` if available.
    /// - If that fails or times out, delegates to the launcher's
    ///   `terminate()` method, which handles SIGTERM/SIGKILL escalation.
    ///
    /// If the process was already in a terminal state when called,
    /// returns [`TerminateError::AlreadyTerminated`].
    ///
    /// # Parameters
    /// - `timeout`: Grace period to wait after graceful shutdown before
    ///   escalating.
    /// - `reason`: Human-readable reason for termination.
    ///
    /// # Returns
    /// - `Ok(ProcStatus)` if the process exited during the
    ///   termination sequence.
    /// - `Err(TerminateError)` if already exited, signaling failed,
    ///   or the channel was lost.
    async fn terminate(
        &self,
        cx: &impl context::Actor,
        timeout: Duration,
        reason: &str,
    ) -> Result<ProcStatus, TerminateError<Self::TerminalStatus>> {
        // If already terminal, return that.
        let st0 = self.status();
        if st0.is_exit() {
            tracing::debug!(?st0, "terminate(): already terminal");
            return Err(TerminateError::AlreadyTerminated(st0));
        }
        self.record_host_stop();

        // Before signaling, try to close actors normally. Only works if
        // they are in the Ready state and have an Agent we can message.
        let agent = self.agent_ref();
        if let Some(agent) = agent {
            match self.send_stop_all(cx, agent.clone(), timeout, reason).await {
                Ok(st) => return Ok(st),
                Err(e) => {
                    // Variety of possible errors, proceed with launcher termination.
                    tracing::warn!(
                        "ProcAgent {} could not successfully stop all actors: {}",
                        agent.actor_addr(),
                        e,
                    );
                }
            }
        }

        // Mark "Stopping" (ok if state races).
        let _ = self.mark_stopping();

        // Delegate to launcher for SIGTERM/SIGKILL escalation.
        tracing::info!(proc_id = %self.proc_id, ?timeout, "terminate(): delegating to launcher");
        let ref_proc_id: ProcAddr = self.proc_id.clone();
        if let Some(launcher) = self.launcher.upgrade() {
            if let Err(e) = launcher.terminate(&ref_proc_id, timeout).await {
                tracing::warn!(proc_id = %self.proc_id, error=%e, "terminate(): launcher termination failed");
                return Err(TerminateError::Io(anyhow::anyhow!(
                    "launcher termination failed: {}",
                    e
                )));
            }
        } else {
            // Launcher dropped - its Drop is killing all procs anyway.
            tracing::debug!(proc_id = %self.proc_id, "terminate(): launcher gone, proc cleanup in progress");
        }

        // Wait for the exit monitor to observe terminal state.
        let st = self.wait_inner().await;
        if st.is_exit() {
            tracing::info!(proc_id = %self.proc_id, ?st, "terminate(): exited");
            Ok(st)
        } else {
            Err(TerminateError::ChannelClosed)
        }
    }

    /// Forcibly kill the underlying OS process.
    ///
    /// This bypasses any graceful shutdown semantics and immediately
    /// delegates to the launcher's `kill()` method. It is intended as
    /// a last-resort termination mechanism when `terminate()` fails or
    /// when no grace period is desired.
    ///
    /// # Behavior
    /// - If the process was already in a terminal state, returns
    ///   [`TerminateError::AlreadyTerminated`].
    /// - Otherwise delegates to the launcher's `kill()` method.
    /// - Then waits for the exit monitor to observe a terminal state.
    ///
    /// # Returns
    /// - `Ok(ProcStatus)` if the process exited after kill.
    /// - `Err(TerminateError)` if already exited, signaling failed,
    ///   or the channel was lost.
    async fn kill(&self) -> Result<ProcStatus, TerminateError<Self::TerminalStatus>> {
        // If already terminal, return that.
        let st0 = self.status();
        if st0.is_exit() {
            return Err(TerminateError::AlreadyTerminated(st0));
        }
        self.record_host_stop();

        // Delegate to launcher for kill.
        tracing::info!(proc_id = %self.proc_id, "kill(): delegating to launcher");
        let ref_proc_id: ProcAddr = self.proc_id.clone();
        if let Some(launcher) = self.launcher.upgrade() {
            if let Err(e) = launcher.kill(&ref_proc_id).await {
                tracing::warn!(proc_id = %self.proc_id, error=%e, "kill(): launcher kill failed");
                return Err(TerminateError::Io(anyhow::anyhow!(
                    "launcher kill failed: {}",
                    e
                )));
            }
        } else {
            // Launcher dropped - its Drop is killing all procs anyway.
            tracing::debug!(proc_id = %self.proc_id, "kill(): launcher gone, proc cleanup in progress");
        }

        // Wait for exit monitor to record terminal status.
        let st = self.wait_inner().await;
        if st.is_exit() {
            Ok(st)
        } else {
            Err(TerminateError::ChannelClosed)
        }
    }

    fn terminal_actor_status(&self) -> Option<BoxFuture<'static, ActorStatus>> {
        let handle = self.clone();
        Some(
            async move {
                let status = handle
                    .wait()
                    .await
                    .expect("the handle holds its status sender, so the channel stays open");
                let actor_status = proc_status_to_actor_status(Some(status.clone()));
                let host_stop_begun = match *handle
                    .exit_timing
                    .lock()
                    .expect("exit timing mutex poisoned")
                {
                    ExitTiming::Observed { host_stop_begun } => host_stop_begun,
                    ExitTiming::Pending { .. } => {
                        panic!("terminal status requires an exit observation")
                    }
                };
                if actor_status.is_failed() && host_stop_begun {
                    ActorStatus::Stopped(format!(
                        "the process this actor was running on was stopped: {status}"
                    ))
                } else {
                    actor_status
                }
            }
            .boxed(),
        )
    }
}

/// A specification of the command used to bootstrap procs.
#[derive(Debug, Named, Serialize, Deserialize, Clone)]
pub struct BootstrapCommand {
    pub program: PathBuf,
    pub arg0: Option<String>,
    pub args: Vec<String>,
    /// Environment variables for the child process. If `inherit_env`
    /// is set, these are applied on top of the spawning process's
    /// environment; otherwise, the child starts from an empty
    /// environment. These take precedence over `env_remove`.
    /// Launchers set their bootstrap variables after these.
    pub env: HashMap<String, String>,
    /// Environment variables to remove from the inherited
    /// environment.
    pub env_remove: HashSet<String>,
    /// Whether the child process inherits the environment of the
    /// process that spawns it (typically the host agent).
    pub inherit_env: bool,
}
wirevalue::register_type!(BootstrapCommand);

impl Default for BootstrapCommand {
    fn default() -> Self {
        Self {
            program: PathBuf::new(),
            arg0: None,
            args: vec![],
            env: HashMap::new(),
            env_remove: HashSet::new(),
            inherit_env: true,
        }
    }
}

impl std::hash::Hash for BootstrapCommand {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.program.hash(state);
        self.arg0.hash(state);
        self.args.hash(state);
        let mut pairs: Vec<_> = self.env.iter().collect();
        pairs.sort();
        pairs.hash(state);
        let mut removed: Vec<_> = self.env_remove.iter().collect();
        removed.sort();
        removed.hash(state);
        self.inherit_env.hash(state);
    }
}

impl PartialEq for BootstrapCommand {
    fn eq(&self, other: &Self) -> bool {
        self.program == other.program
            && self.arg0 == other.arg0
            && self.args == other.args
            && self.env == other.env
            && self.env_remove == other.env_remove
            && self.inherit_env == other.inherit_env
    }
}

impl Eq for BootstrapCommand {}

impl BootstrapCommand {
    /// Creates a bootstrap command specification to replicate the
    /// invocation of the currently running process.
    pub fn current() -> io::Result<Self> {
        let mut args: VecDeque<String> = std::env::args().collect();
        let arg0 = args.pop_front();

        Ok(Self {
            program: std::env::current_exe()?,
            arg0,
            args: args.into(),
            ..Default::default()
        })
    }

    /// Create a new `Command` reflecting this bootstrap command
    /// configuration.
    pub fn new(&self) -> Command {
        let mut cmd = Command::new(&self.program);
        if let Some(arg0) = &self.arg0 {
            cmd.arg0(arg0);
        }
        for arg in &self.args {
            cmd.arg(arg);
        }
        if !self.inherit_env {
            cmd.env_clear();
        }
        for k in &self.env_remove {
            cmd.env_remove(k);
        }
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        cmd
    }

    /// Bootstrap command used for testing, invoking the Buck-built
    /// `monarch/hyperactor_mesh/bootstrap` binary.
    ///
    /// Intended for integration tests where we need to spawn real
    /// bootstrap processes under proc manager control. Not available
    /// outside of test builds.
    #[cfg(test)]
    #[cfg(fbcode_build)]
    pub(crate) fn test() -> Self {
        Self {
            program: crate::testresource::get("monarch/hyperactor_mesh/bootstrap"),
            ..Default::default()
        }
    }
}

impl<T: Into<PathBuf>> From<T> for BootstrapCommand {
    /// Creates a bootstrap command from the provided path.
    fn from(s: T) -> Self {
        Self {
            program: s.into(),
            ..Default::default()
        }
    }
}

/// Selects which built-in process launcher backend to use for
/// spawning procs.
///
/// This is an internal "implementation choice" control for the
/// `ProcLauncher` abstraction: both variants are expected to satisfy
/// the same lifecycle contract (launch, observe exit,
/// terminate/kill), but they differ in *how* the OS process is
/// supervised.
///
/// Variants:
/// - [`LauncherKind::Native`]: spawns and supervises child processes
///   directly using `tokio::process` (traditional parent/child
///   model).
/// - [`LauncherKind::Systemd`]: delegates supervision to `systemd
///   --user` by creating transient `.service` units and observing
///   lifecycle via D-Bus.
///
/// Configuration/parsing:
/// - The empty string and `"native"` map to [`LauncherKind::Native`]
///   (default).
/// - `"systemd"` maps to [`LauncherKind::Systemd`].
/// - Any other value is rejected as [`io::ErrorKind::InvalidInput`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LauncherKind {
    /// Spawn and supervise OS children directly (tokio-based
    /// launcher).
    Native,
    /// Spawn via transient `systemd --user` units and observe via
    /// D-Bus.
    #[cfg(target_os = "linux")]
    Systemd,
}

impl FromStr for LauncherKind {
    type Err = io::Error;

    /// Parse a launcher kind from configuration text.
    ///
    /// Accepted values (case-insensitive, surrounding whitespace
    /// ignored):
    /// - `""` or `"native"` → [`LauncherKind::Native`]
    /// - `"systemd"` → [`LauncherKind::Systemd`] (Linux only)
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] for any other string.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "native" => Ok(Self::Native),
            #[cfg(target_os = "linux")]
            "systemd" => Ok(Self::Systemd),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "unknown proc launcher kind {other:?}; expected 'native'{}",
                    if cfg!(target_os = "linux") {
                        " or 'systemd'"
                    } else {
                        ""
                    }
                ),
            )),
        }
    }
}

/// Host-side manager for launching and supervising **bootstrap
/// processes** (via the `bootstrap` entry point).
///
/// `BootstrapProcManager` is responsible for:
/// - choosing and constructing the configured [`ProcLauncher`]
///   backend,
/// - preparing the bootstrap command/environment for each proc,
/// - tracking proc lifecycle state via [`BootstrapProcHandle`] /
///   [`ProcStatus`],
/// - providing status/query APIs over the set of active procs.
///
/// It maintains an async registry mapping [`ProcAddr`] →
/// [`BootstrapProcHandle`] for lifecycle queries and exit
/// observation.
///
/// ## Stdio and cleanup
///
/// Stdio handling and shutdown/cleanup behavior are
/// **launcher-dependent**:
/// - The native launcher may capture/tail stdout/stderr and manages
///   OS child processes directly.
/// - The systemd launcher delegates supervision to systemd transient
///   units on the user manager and does not expose a PID; stdio is
///   managed by systemd.
///
/// On drop/shutdown, process cleanup is *best-effort* and performed
/// via the selected launcher (e.g. direct child termination for
/// native, `StopUnit` for systemd).
pub struct BootstrapProcManager {
    /// The process launcher backend. Initialized on first use via
    /// `launcher()`, or explicitly via `set_launcher()`.
    launcher: OnceLock<Arc<dyn ProcLauncher>>,

    /// The command specification used to bootstrap new processes.
    command: BootstrapCommand,

    /// Async registry of running children, keyed by [`ProcAddr`]. Holds
    /// [`BootstrapProcHandle`]s so callers can query or monitor
    /// status.
    children: Arc<tokio::sync::Mutex<HashMap<ProcAddr, BootstrapProcHandle>>>,

    /// FileMonitor that aggregates logs from all children. None if
    /// file monitor creation failed.
    file_appender: Option<Arc<crate::logging::FileAppender>>,

    /// Directory for storing proc socket files. Procs place their
    /// sockets in this directory, so that they can be looked up by
    /// other procs for direct transfer. `None` when no candidate
    /// directory is usable; Unix procs then serve over loopback TCP.
    socket_dir: Option<TempDir>,

    /// The same gateway used by the host's existing message listener.
    /// New per-VM receive tasks route messages through it too.
    gateway: Gateway,

    /// Receives each spawned proc's cleanup outcome once its exit monitor
    /// finishes.
    #[cfg(test)]
    cleanup_probe: Option<tokio::sync::mpsc::UnboundedSender<(ProcAddr, ExitCleanup)>>,
}

/// What a spawned proc's exit monitor observed while cleaning up.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExitCleanup {
    /// Whether the readiness-callback task finished within the bound.
    callback_task_joined: bool,
    /// The hybrid-vsock release outcome, for hybrid-vsock procs.
    release: Option<ReleaseOutcome>,
}

impl BootstrapProcManager {
    /// Construct a manager using the given bootstrap command and host gateway.
    ///
    /// Pass the same gateway that the host uses for its message listeners.
    /// Hybrid-vsock setup uses it to route messages from each VM's new
    /// host-side receive task.
    pub(crate) fn new(command: BootstrapCommand, gateway: Gateway) -> Result<Self, io::Error> {
        let file_appender = if hyperactor_config::global::get(MESH_ENABLE_FILE_CAPTURE) {
            match crate::logging::FileAppender::new() {
                Some(fm) => {
                    tracing::info!("file appender created successfully");
                    Some(Arc::new(fm))
                }
                None => {
                    tracing::warn!("failed to create file appender");
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            launcher: OnceLock::new(),
            command,
            children: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            file_appender,
            socket_dir: runtime_dir(),
            gateway,
            #[cfg(test)]
            cleanup_probe: None,
        })
    }

    #[cfg(test)]
    fn with_cleanup_probe(
        mut self,
        probe: tokio::sync::mpsc::UnboundedSender<(ProcAddr, ExitCleanup)>,
    ) -> Self {
        self.cleanup_probe = Some(probe);
        self
    }

    /// Install a custom launcher.
    ///
    /// Returns error if already initialized (by prior
    /// `set_launcher()` OR by a spawn that triggered default init via
    /// `launcher()`).
    ///
    /// Must be called before any spawn operation that would
    /// initialize the default launcher.
    pub fn set_launcher(&self, launcher: Arc<dyn ProcLauncher>) -> Result<(), ProcLauncherError> {
        if launcher.reachability() == ProcReachability::HybridVsock && !cfg!(target_os = "linux") {
            return Err(ProcLauncherError::Other(
                "hybrid vsock reachability requires linux".into(),
            ));
        }
        self.launcher.set(launcher).map_err(|_| {
            ProcLauncherError::Other(
                "launcher already initialized; call set_proc_launcher before first spawn".into(),
            )
        })
    }

    /// Get the launcher, initializing with the default if not already
    /// set.
    ///
    /// Once this is called, any subsequent calls to `set_launcher()`
    /// will fail.
    pub fn launcher(&self) -> &Arc<dyn ProcLauncher> {
        self.launcher.get_or_init(|| {
            let kind_str = hyperactor_config::global::get_cloned(MESH_PROC_LAUNCHER_KIND);
            let kind: LauncherKind = kind_str.parse().unwrap_or(LauncherKind::Native);
            tracing::info!(kind = ?kind, config_value = %kind_str, "using default proc launcher");
            match kind {
                LauncherKind::Native => Arc::new(NativeProcLauncher::new()),
                #[cfg(target_os = "linux")]
                LauncherKind::Systemd => Arc::new(SystemdProcLauncher::new()),
            }
        })
    }

    /// The bootstrap command used to launch processes.
    pub fn command(&self) -> &BootstrapCommand {
        &self.command
    }

    /// The socket directory, where per-proc Unix sockets are placed.
    pub fn socket_dir(&self) -> Option<&Path> {
        self.socket_dir.as_ref().map(TempDir::path)
    }

    /// Return the current [`ProcStatus`] for the given [`ProcAddr`], if
    /// the proc is known to this manager.
    ///
    /// This queries the live [`BootstrapProcHandle`] stored in the
    /// manager's internal map. It provides an immediate snapshot of
    /// lifecycle state (`Starting`, `Running`, `Stopping`, `Stopped`,
    /// etc.).
    ///
    /// Returns `None` if the manager has no record of the proc (e.g.
    /// never spawned here, or entry already removed).
    pub async fn status(&self, proc_id: &ProcAddr) -> Option<ProcStatus> {
        self.children.lock().await.get(proc_id).map(|h| h.status())
    }

    /// Return a watch receiver for the given proc's status stream,
    /// if the proc is known to this manager.
    pub async fn watch(
        &self,
        proc_id: &ProcAddr,
    ) -> Option<tokio::sync::watch::Receiver<ProcStatus>> {
        self.children.lock().await.get(proc_id).map(|h| h.watch())
    }

    /// Non-blocking stop: send `StopAll`, then spawn a background task
    /// that waits for exit and escalates if needed.
    ///
    /// The handle stays in `children` so that [`status()`] continues
    /// to reflect the live lifecycle (Stopping -> Stopped/Killed/Failed).
    /// Idempotent: no-ops if the proc is already stopping or exited.
    pub(crate) async fn request_stop(
        &self,
        cx: &impl context::Actor,
        proc: &ProcAddr,
        timeout: Duration,
        reason: &str,
    ) {
        let handle = {
            let guard = self.children.lock().await;
            guard.get(proc).cloned()
        };

        let Some(handle) = handle else { return };

        let status = handle.status();
        if status.is_exit() || matches!(status, ProcStatus::Stopping { .. }) {
            return;
        }
        handle.record_host_stop();

        if let Some(agent) = handle.agent_ref() {
            let mut agent_port = agent.port();
            agent_port.return_undeliverable(false);
            let _ = agent_port.post(
                cx,
                resource::StopAll {
                    reason: reason.to_string(),
                },
            );
        }

        let _ = handle.mark_stopping();
        tokio::spawn(async move {
            handle.wait_or_brutally_kill(timeout).await;
        });
    }

    /// Prepares communication between this host and one proc before launch.
    ///
    /// Supplies the existing host message address for Unix, or the host's
    /// gateway for hybrid vsock. Returns the proc's startup addresses and
    /// the readiness receiver and resources the manager keeps on the host.
    fn prepare_connections(
        &self,
        reachability: ProcReachability,
        proc_id: &ProcAddr,
        host_backend: ChannelAddr,
    ) -> Result<ProcConnectionSetup, HostError> {
        match reachability {
            // Unix procs connect to host_backend; its listener already routes
            // messages through the host's gateway.
            // Only a missing or too-long socket path falls back to TCP; other
            // setup errors go to the caller.
            ProcReachability::Unix => match UnixServeAddr::new(self.socket_dir(), proc_id) {
                UnixServeAddr::Available(serve_addr) => {
                    ProcConnectionSetup::create_unix(serve_addr, host_backend)
                }
                UnixServeAddr::Unavailable(reason) => {
                    tracing::warn!(
                        %proc_id,
                        "unix socket unavailable, serving proc over loopback tcp: {reason:#}"
                    );
                    ProcConnectionSetup::create_tcp(host_backend)
                }
            },
            // A VM cannot connect to host_backend directly. Create a listener it
            // can reach, supplying the same gateway to route its messages.
            ProcReachability::HybridVsock => {
                let socket_dir = self.socket_dir().ok_or_else(|| {
                    HostError::ProcessConfigurationFailure(
                        proc_id.clone(),
                        anyhow::anyhow!("hybrid vsock requires a socket directory"),
                    )
                })?;
                ProcConnectionSetup::create_hybrid_vsock(proc_id, socket_dir, &self.gateway)
            }
        }
    }

    fn spawn_exit_monitor(
        &self,
        proc_id: ProcAddr,
        handle: BootstrapProcHandle,
        exit_rx: tokio::sync::oneshot::Receiver<ProcExitResult>,
        callback_task: tokio::task::JoinHandle<()>,
        resources: ProcResources,
    ) {
        #[cfg(test)]
        let cleanup_probe = self.cleanup_probe.clone();
        tokio::spawn(async move {
            async {
                // Wait for the launcher to report terminal status.
                let exit_result = match exit_rx.await {
                    Ok(res) => res,
                    Err(_) => {
                        // exit_rx sender was dropped without sending - launcher error.
                        let _ = handle.mark_failed("exit_rx sender dropped unexpectedly");
                        tracing::error!(
                            name = "ProcStatus",
                            status = "Exited::ChannelDropped",
                            %proc_id,
                            "exit channel closed without result"
                        );
                        return;
                    }
                };
                // Freeze the classification before awaiting diagnostics, so
                // a stop during cleanup cannot change the observed outcome.
                handle.record_exit(exit_result.observed_at);

                // Collect stderr tail from StreamFwder if we captured stdio.
                // The launcher may also provide stderr_tail in exit_result;
                // prefer StreamFwder's tail if available (more complete).
                let mut stderr_tail: Vec<String> = Vec::new();
                let (stdout_mon, stderr_mon) = handle.take_stream_monitors();

                if let Some(t) = stderr_mon {
                    let (lines, _bytes) = t.abort().await;
                    stderr_tail = lines;
                }
                if let Some(t) = stdout_mon {
                    let (_lines, _bytes) = t.abort().await;
                }

                // Fall back to launcher-provided tail if we didn't capture.
                if stderr_tail.is_empty()
                    && let Some(tail) = exit_result.stderr_tail
                {
                    stderr_tail = tail;
                }

                let tail_str = if stderr_tail.is_empty() {
                    None
                } else {
                    Some(stderr_tail.join("\n"))
                };

                match exit_result.kind {
                    ProcExitKind::Exited { code } => {
                        let _ = handle.mark_stopped(code, stderr_tail);
                        tracing::info!(
                            name = "ProcStatus",
                            status = "Exited::ExitWithCode",
                            %proc_id,
                            exit_code = code,
                            tail = tail_str,
                            "proc exited with code {code}"
                        );
                    }
                    ProcExitKind::Signaled {
                        signal,
                        core_dumped,
                    } => {
                        let _ = handle.mark_killed(signal, core_dumped, stderr_tail);
                        tracing::info!(
                            name = "ProcStatus",
                            status = "Exited::KilledBySignal",
                            %proc_id,
                            tail = tail_str,
                            "killed by signal {signal}"
                        );
                    }
                    ProcExitKind::Failed { reason } => {
                        let _ = handle.mark_failed(&reason);
                        tracing::info!(
                            name = "ProcStatus",
                            status = "Exited::Failed",
                            %proc_id,
                            tail = tail_str,
                            "proc failed: {reason}"
                        );
                    }
                }
            }
            .await;

            // RCH-7: bound the readiness-task wait after terminal status.
            let callback_task_joined = matches!(
                tokio::time::timeout(ProcConnectionSetup::RELEASE_TIMEOUT, callback_task).await,
                Ok(Ok(()))
            );
            // RCH-5: release resources even when the launcher drops exit_rx.
            let release = resources.release().await;
            #[cfg(test)]
            if let Some(probe) = cleanup_probe {
                let _ = probe.send((
                    proc_id.clone(),
                    ExitCleanup {
                        callback_task_joined,
                        release,
                    },
                ));
            }
            #[cfg(not(test))]
            let _ = (callback_task_joined, release);
        });
    }
}

pub use crate::proc_launcher::ProcBind;

/// The configuration used for bootstrapped procs.
pub struct BootstrapProcConfig {
    /// The proc's create rank.
    pub create_rank: usize,

    /// Config values to set on the spawned proc's global config,
    /// at the `ClientOverride` layer.
    pub client_config_override: Attrs,

    /// Optional per-process CPU/NUMA binding configuration.
    /// When set, the bootstrap command is wrapped with `numactl`
    /// (on NUMA systems) or `taskset` (Linux fallback) before launch.
    pub proc_bind: Option<ProcBind>,
    /// Optional bootstrap command override. When set, this command is used
    /// to spawn the proc instead of the manager's default bootstrap command.
    pub bootstrap_command: Option<BootstrapCommand>,
}

struct LaunchCleanup {
    launcher: Arc<dyn ProcLauncher>,
    proc_id: Option<ProcAddr>,
}

impl LaunchCleanup {
    fn disarm(mut self) {
        self.proc_id = None;
    }
}

impl Drop for LaunchCleanup {
    fn drop(&mut self) {
        let Some(proc_id) = self.proc_id.take() else {
            return;
        };
        let launcher = Arc::clone(&self.launcher);

        tokio::spawn(async move {
            if let Err(error) = launcher.kill(&proc_id).await {
                tracing::warn!(%proc_id, %error, "failed to clean up interrupted proc launch");
            }
        });
    }
}

#[async_trait]
impl ProcManager for BootstrapProcManager {
    type Handle = BootstrapProcHandle;

    type Config = BootstrapProcConfig;

    /// Return the [`ChannelTransport`] used by this proc manager.
    ///
    /// For `BootstrapProcManager` this is always
    /// [`ChannelTransport::Unix`], since all procs are spawned
    /// locally on the same host and communicate over Unix domain
    /// sockets.
    fn transport(&self) -> ChannelTransport {
        ChannelTransport::Unix
    }

    /// Launch a proc through the configured launcher and track its lifecycle.
    ///
    /// Uses `Self::prepare_connections` to prepare communication with
    /// the proc. Puts the proc's addresses in a [`Bootstrap::Proc`] payload
    /// and passes it, the bootstrap command, and launch options to
    /// [`ProcLauncher::launch`]. The launcher starts the process or VM.
    ///
    /// After launch, creates a [`BootstrapProcHandle`], records it as
    /// [`ProcStatus::Running`], and registers it in the manager's children
    /// map. If the launcher supplies captured output, starts tasks to
    /// retain or forward it according to the logging configuration.
    ///
    /// A readiness task receives the proc's startup report, records its
    /// message address and agent reference, and marks the handle ready.
    /// An exit monitor receives the launcher's exit report, updates the
    /// handle's status, and releases the retained host-side resources.
    ///
    /// Returns the handle after launch and registration, without waiting
    /// for readiness. Setup and launch errors are returned as [`HostError`].
    #[hyperactor::instrument(fields(proc_id=proc_id.to_string(), addr=backend_addr.to_string()))]
    async fn spawn(
        &self,
        proc_id: ProcAddr,
        backend_addr: ChannelAddr,
        config: BootstrapProcConfig,
    ) -> Result<Self::Handle, HostError> {
        let launcher = Arc::clone(self.launcher());
        // RCH-4: reject invalid connection paths before invoking the launcher.
        let connections =
            self.prepare_connections(launcher.reachability(), &proc_id, backend_addr)?;

        // Decide whether we need to capture stdio.
        let overrides = &config.client_config_override;
        let enable_forwarding = override_or_global(overrides, MESH_ENABLE_LOG_FORWARDING);
        let enable_file_capture = override_or_global(overrides, MESH_ENABLE_FILE_CAPTURE);
        let tail_size = override_or_global(overrides, MESH_TAIL_LOG_LINES);
        let need_stdio = enable_forwarding || enable_file_capture || tail_size > 0;

        // RCH-1, RCH-2: send the prepared addresses without replacing them.
        let mode = Bootstrap::Proc {
            proc_id: proc_id.clone(),
            backend_addr: connections.proc.backend_addr,
            callback_addr: connections.proc.readiness_addr,
            socket_dir_path: self.socket_dir().map(Path::to_owned),
            config: Some(config.client_config_override.clone()),
            serve_addr: Some(connections.proc.serve_addr),
        };

        // Build LaunchOptions for the launcher.
        let bootstrap_payload = mode
            .to_env_safe_string()
            .map_err(|e| HostError::ProcessConfigurationFailure(proc_id.clone(), e.into()))?;

        let opts = LaunchOptions {
            bootstrap_payload,
            process_name: format_process_name(&proc_id.clone()),
            command: config
                .bootstrap_command
                .as_ref()
                .unwrap_or(&self.command)
                .clone(),
            want_stdio: need_stdio,
            tail_lines: tail_size,
            log_channel: if enable_forwarding {
                Some(ChannelAddr::any(ChannelTransport::Unix))
            } else {
                None
            },
            proc_bind: config.proc_bind.clone(),
            vsock_uds_path: connections.host.resources.vsock_uds_path(),
        };

        // Launch via the configured launcher backend.
        tracing::info!(proc_id = %proc_id, "launching proc with opts={opts:?}");
        let ref_proc_id: ProcAddr = proc_id.clone();
        let launch_result = match AssertUnwindSafe(launcher.launch(&ref_proc_id, opts.clone()))
            .catch_unwind()
            .await
        {
            Ok(Ok(launch_result)) => launch_result,
            Ok(Err(error)) => {
                let io_err = match error {
                    ProcLauncherError::Launch(io_err) => io_err,
                    other => std::io::Error::other(other.to_string()),
                };
                // RCH-5: an ordinary launch error releases prepared resources.
                connections.host.resources.release().await;
                return Err(HostError::ProcessSpawnFailure(
                    proc_id.clone(),
                    format!("{:?}", opts.command),
                    io_err,
                ));
            }
            Err(panic) => {
                if let Err(error) = launcher.kill(&ref_proc_id).await {
                    tracing::warn!(proc_id = %ref_proc_id, %error, "failed to clean up panicked proc launch");
                }
                std::panic::resume_unwind(panic);
            }
        };
        let cleanup = LaunchCleanup {
            launcher,
            proc_id: Some(proc_id.clone()),
        };

        // Wire up StreamFwders if stdio was captured.
        let (out_fwder, err_fwder) = match launch_result.stdio {
            StdioHandling::Captured { stdout, stderr } => {
                let (file_stdout, file_stderr) = if enable_file_capture {
                    match self.file_appender.as_deref() {
                        Some(fm) => (
                            Some(fm.addr_for(OutputTarget::Stdout)),
                            Some(fm.addr_for(OutputTarget::Stderr)),
                        ),
                        None => {
                            tracing::warn!("enable_file_capture=true but no FileAppender");
                            (None, None)
                        }
                    }
                } else {
                    (None, None)
                };

                let out = StreamFwder::start(
                    stdout,
                    file_stdout,
                    OutputTarget::Stdout,
                    tail_size,
                    opts.log_channel.clone(),
                    &ref_proc_id,
                    config.create_rank,
                );
                let err = StreamFwder::start(
                    stderr,
                    file_stderr,
                    OutputTarget::Stderr,
                    tail_size,
                    opts.log_channel.clone(),
                    &ref_proc_id,
                    config.create_rank,
                );
                (Some(out), Some(err))
            }
            StdioHandling::Inherited | StdioHandling::ManagedByLauncher => {
                if !need_stdio {
                    tracing::info!(
                        %proc_id, enable_forwarding, enable_file_capture, tail_size,
                        "child stdio NOT captured (forwarding/file_capture/tail all disabled)"
                    );
                }
                (None, None)
            }
        };

        // Create handle with launcher reference for terminate/kill delegation.
        let handle = BootstrapProcHandle::new(proc_id.clone(), Arc::downgrade(self.launcher()));
        handle.mark_running(launch_result.started_at);
        handle.set_stream_monitors(out_fwder, err_fwder);

        // Retain handle for lifecycle management.
        {
            let mut children = self.children.lock().await;
            children.insert(proc_id.clone(), handle.clone());
        }

        // RCH-7: handle the proc's readiness report. Stop waiting once the
        // proc is terminal, so the readiness listener does not outlive it.
        let h = handle.clone();
        let callback_task = tokio::spawn(async move {
            let mut readiness_rx = connections.host.readiness_rx;
            let mut status = h.watch();
            tokio::select! {
                received = readiness_rx.recv() => match received {
                    Ok((addr, agent)) => {
                        let _ = h.mark_ready(addr, agent);
                    }
                    Err(e) => {
                        // Child never called back; record failure.
                        let _ = h.mark_failed(format!("bootstrap callback failed: {e}"));
                    }
                },
                _ = status.wait_for(ProcStatus::is_exit) => {}
            }
            let _ = tokio::time::timeout(ProcConnectionSetup::RELEASE_TIMEOUT, readiness_rx.join())
                .await;
        });

        // Kick off an exit monitor that updates ProcStatus when the
        // launcher reports terminal status, then releases the proc's
        // listeners.
        // RCH-5: move retained resources to the exit monitor only after launch.
        self.spawn_exit_monitor(
            proc_id.clone(),
            handle.clone(),
            launch_result.exit_rx,
            callback_task,
            connections.host.resources,
        );

        // Callers do `handle.read().await` for mesh readiness.
        cleanup.disarm();
        Ok(handle)
    }
}

#[async_trait]
impl SingleTerminate for BootstrapProcManager {
    /// Attempt to gracefully terminate one child procs managed by
    /// this `BootstrapProcManager`.
    ///
    /// Each child handle is asked to `terminate(timeout)`, which
    /// sends SIGTERM, waits up to the deadline, and escalates to
    /// SIGKILL if necessary. Termination is attempted concurrently,
    /// with at most `max_in_flight` tasks running at once.
    ///
    /// Logs a warning for each failure.
    async fn terminate_proc(
        &self,
        cx: &impl context::Actor,
        proc: &ProcAddr,
        timeout: Duration,
        reason: &str,
    ) -> Result<(Vec<ActorAddr>, Vec<ActorAddr>), anyhow::Error> {
        // Snapshot to avoid holding the lock across awaits.
        let proc_handle: Option<BootstrapProcHandle> = {
            let mut guard = self.children.lock().await;
            guard.remove(proc)
        };

        if let Some(h) = proc_handle {
            h.terminate(cx, timeout, reason)
                .await
                .map(|_| (Vec::new(), Vec::new()))
                .map_err(|e| e.into())
        } else {
            Err(anyhow::anyhow!("proc doesn't exist: {}", proc))
        }
    }
}

#[async_trait]
impl BulkTerminate for BootstrapProcManager {
    /// Attempt to gracefully terminate all child procs managed by
    /// this `BootstrapProcManager`.
    ///
    /// Each child handle is asked to `terminate(timeout)`, which
    /// sends SIGTERM, waits up to the deadline, and escalates to
    /// SIGKILL if necessary. Termination is attempted concurrently,
    /// with at most `max_in_flight` tasks running at once.
    ///
    /// Returns a [`TerminateSummary`] with counts of how many procs
    /// were attempted, how many successfully terminated (including
    /// those that were already terminal), and how many failed.
    ///
    /// Logs a warning for each failure.
    async fn terminate_all(
        &self,
        cx: &impl context::Actor,
        timeout: Duration,
        max_in_flight: usize,
        reason: &str,
    ) -> TerminateSummary {
        // Drain the children list to avoid holding the lock across awaits and
        // avoid subsequent calls from trying to terminate again.
        let handles: Vec<BootstrapProcHandle> = {
            let mut guard = self.children.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };

        let attempted = handles.len();
        let mut ok = 0usize;

        let results = stream::iter(handles.into_iter().map(|h| async move {
            match h.terminate(cx, timeout, reason).await {
                Ok(_) | Err(TerminateError::AlreadyTerminated(_)) => {
                    // Treat "already terminal" as success.
                    true
                }
                Err(e) => {
                    tracing::warn!(error=%e, "terminate_all: failed to terminate child");
                    false
                }
            }
        }))
        .buffer_unordered(max_in_flight.max(1))
        .collect::<Vec<bool>>()
        .await;

        for r in results {
            if r {
                ok += 1;
            }
        }

        TerminateSummary {
            attempted,
            ok,
            failed: attempted.saturating_sub(ok),
        }
    }
}

/// Entry point to processes managed by hyperactor_mesh. Any process that is part
/// of a hyperactor_mesh program should call [`bootstrap`], which then configures
/// the process according to how it is invoked.
///
/// If bootstrap returns any error, it is defunct from the point of view of hyperactor_mesh,
/// and the process should likely exit:
///
/// ```ignore
/// let err = hyperactor_mesh::bootstrap().await;
/// tracing::error("could not bootstrap mesh process: {}", err);
/// std::process::exit(1);
/// ```
///
/// Use [`bootstrap_or_die`] to implement this behavior directly.
/// Else if the bootstrap returns Ok, the process has cleaned up successfully and
/// should exit the "main" of the program.
pub async fn bootstrap() -> anyhow::Result<i32> {
    let Some(boot) = Bootstrap::get_from_env()? else {
        anyhow::bail!(
            "bootstrap: no bootstrap mode configured (HYPERACTOR_MESH_BOOTSTRAP_MODE unset)"
        );
    };
    boot.bootstrap().await
}

/// A variant of [`bootstrap`] that logs the error and exits the process
/// if bootstrapping fails.
pub async fn bootstrap_or_die() -> ! {
    match bootstrap().await {
        Ok(exit_code) => std::process::exit(exit_code),
        Err(err) => {
            let _ = writeln!(Debug, "failed to bootstrap mesh process: {}", err);
            tracing::error!("failed to bootstrap mesh process: {}", err);
            std::process::exit(1);
        }
    }
}

#[derive(enum_as_inner::EnumAsInner)]
enum DebugSink {
    File(std::fs::File),
    Sink,
}

impl DebugSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            DebugSink::File(f) => f.write(buf),
            DebugSink::Sink => Ok(buf.len()),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            DebugSink::File(f) => f.flush(),
            DebugSink::Sink => Ok(()),
        }
    }
}

fn debug_sink() -> &'static Mutex<DebugSink> {
    static DEBUG_SINK: OnceLock<Mutex<DebugSink>> = OnceLock::new();
    DEBUG_SINK.get_or_init(|| {
        let debug_path = {
            let mut p = std::env::temp_dir();
            if let Ok(user) = std::env::var("USER") {
                p.push(user);
            }
            std::fs::create_dir_all(&p).ok();
            p.push("monarch-bootstrap-debug.log");
            p
        };
        let sink = if debug_path.exists() {
            match OpenOptions::new()
                .append(true)
                .create(true)
                .open(debug_path.clone())
            {
                Ok(f) => DebugSink::File(f),
                Err(_e) => {
                    eprintln!(
                        "failed to open {} for bootstrap debug logging",
                        debug_path.display()
                    );
                    DebugSink::Sink
                }
            }
        } else {
            DebugSink::Sink
        };
        Mutex::new(sink)
    })
}

/// If true, send `Debug` messages to stderr.
const DEBUG_TO_STDERR: bool = false;

/// A bootstrap specific debug writer. If the file /tmp/monarch-bootstrap-debug.log
/// exists, then the writer's destination is that file; otherwise it discards all writes.
struct Debug;

impl Debug {
    fn is_active() -> bool {
        DEBUG_TO_STDERR || debug_sink().lock().unwrap().is_file()
    }
}

impl Write for Debug {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let res = debug_sink().lock().unwrap().write(buf);
        if DEBUG_TO_STDERR {
            let n = match res {
                Ok(n) => n,
                Err(_) => buf.len(),
            };
            let _ = io::stderr().write_all(&buf[..n]);
        }

        res
    }
    fn flush(&mut self) -> io::Result<()> {
        let res = debug_sink().lock().unwrap().flush();
        if DEBUG_TO_STDERR {
            let _ = io::stderr().flush();
        }
        res
    }
}

/// The address a bootstrapped proc serves on: `serve_addr` when the manager
/// supplied one, otherwise its deterministic socket in `socket_dir`.
pub(crate) fn proc_serve_addr(
    serve_addr: Option<ChannelAddr>,
    socket_dir: Option<&Path>,
    proc_id: &hyperactor::id::ProcId,
) -> anyhow::Result<ChannelAddr> {
    match (serve_addr, socket_dir) {
        (Some(addr), _) => Ok(addr),
        (None, Some(socket_dir)) => Ok(local_proc_addr(socket_dir, proc_id)?.0),
        (None, None) => anyhow::bail!("proc {proc_id}: no serve address and no socket directory"),
    }
}

/// Build the bind/dial [`ChannelAddr`] for a local proc within `socket_dir`.
pub(crate) fn local_proc_addr(
    socket_dir: &Path,
    proc_id: &hyperactor::id::ProcId,
) -> anyhow::Result<(ChannelAddr, PathBuf)> {
    let path = proc_id.to_path_elem(socket_dir);
    let addr = std::os::unix::net::SocketAddr::from_pathname(path.clone())
        .with_context(|| {
            format!(
                "constructing unix socket address for proc {proc_id} \
            at {} ({} bytes); path must fit within SUN_LEN \
             (108 on Linux, 104 on macOS)",
                path.display(),
                path.as_os_str().len()
            )
        })?
        .into();
    Ok((addr, path))
}

/// Bytes reserved under the socket directory for the longest socket path
/// placed there: `vm-XXXXXX/v.sock_10002` for hybrid-vsock procs, plus
/// headroom. Per-proc Unix sockets are shorter.
const SOCKET_PATH_RESERVE: usize = 32;

/// Create the runtime [`TempDir`] for proc sockets in the first candidate
/// parent where it can be created and its socket paths fit a Unix socket
/// address: [`SOCKET_DIR`] (if set), `$XDG_RUNTIME_DIR` (if it exists),
/// the system tempdir (`$TMPDIR`), then `/tmp`. Returns `None` if no
/// candidate works.
fn runtime_dir() -> Option<TempDir> {
    let configured = Some(hyperactor_config::global::get_cloned(SOCKET_DIR))
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from);
    let xdg = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|path| path.is_dir());
    let candidates = configured
        .into_iter()
        .chain(xdg)
        .chain([std::env::temp_dir(), PathBuf::from("/tmp")]);
    runtime_dir_in(candidates)
}

fn runtime_dir_in(candidates: impl IntoIterator<Item = PathBuf>) -> Option<TempDir> {
    let dir = candidates.into_iter().find_map(|parent| {
        match tempfile::tempdir_in(&parent) {
            Ok(dir) if socket_paths_fit(dir.path()) => return Some(dir),
            Ok(dir) => tracing::warn!(
                parent = %parent.display(),
                path_len = dir.path().as_os_str().len(),
                "socket directory candidate too long for unix socket paths"
            ),
            Err(err) => tracing::warn!(
                parent = %parent.display(),
                %err,
                "cannot create socket directory candidate"
            ),
        }
        None
    });
    if dir.is_none() {
        tracing::warn!("no usable socket directory: unix procs will serve over loopback tcp");
    }
    dir
}

/// Whether every socket path placed under `dir` fits a Unix socket address.
fn socket_paths_fit(dir: &Path) -> bool {
    std::os::unix::net::SocketAddr::from_pathname(dir.join("x".repeat(SOCKET_PATH_RESERVE))).is_ok()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use async_trait::async_trait;
    use futures::FutureExt;
    use hyperactor::ActorEnvironment;
    use hyperactor::Location;
    use hyperactor::PortHandle;
    use hyperactor::ProcId;
    use hyperactor::RemoteSpawn;
    use hyperactor::channel::ChannelAddr;
    use hyperactor::channel::ChannelTransport;
    use hyperactor::channel::TcpMode;
    use hyperactor::channel::VsockAddr;
    use hyperactor::mailbox::MailboxSender;
    use hyperactor::mailbox::MessageEnvelope;
    use hyperactor::mailbox::Undeliverable;
    use hyperactor::testing::ids::test_proc_id;
    use hyperactor::testing::ids::test_proc_id_with_addr;
    use timed_test::async_timed_test;

    use super::*;
    use crate::host::service_proc_id;
    use crate::supervision::ProcFailure;
    use crate::supervision::typed_proc_failure;

    #[derive(Clone, Copy)]
    enum CleanupLaunchBehavior {
        Succeed,
        Panic,
    }

    struct CleanupLauncher {
        behavior: CleanupLaunchBehavior,
        killed: tokio::sync::mpsc::UnboundedSender<ProcAddr>,
    }

    #[async_trait]
    impl ProcLauncher for CleanupLauncher {
        async fn launch(
            &self,
            _proc_id: &ProcAddr,
            _opts: LaunchOptions,
        ) -> Result<crate::proc_launcher::LaunchResult, ProcLauncherError> {
            match self.behavior {
                CleanupLaunchBehavior::Succeed => {
                    let (_exit_tx, exit_rx) = tokio::sync::oneshot::channel();
                    Ok(LaunchResult {
                        pid: None,
                        started_at: std::time::SystemTime::now(),
                        stdio: StdioHandling::ManagedByLauncher,
                        exit_rx,
                    })
                }
                CleanupLaunchBehavior::Panic => panic!("test launcher panic"),
            }
        }

        async fn terminate(
            &self,
            _proc_id: &ProcAddr,
            _timeout: Duration,
        ) -> Result<(), ProcLauncherError> {
            unreachable!("cleanup guard test does not terminate a proc")
        }

        async fn kill(&self, proc_id: &ProcAddr) -> Result<(), ProcLauncherError> {
            let _ = self.killed.send(proc_id.clone());
            Ok(())
        }
    }

    fn manager_with_cleanup_launcher(
        behavior: CleanupLaunchBehavior,
    ) -> (
        BootstrapProcManager,
        tokio::sync::mpsc::UnboundedReceiver<ProcAddr>,
    ) {
        let (killed, killed_rx) = tokio::sync::mpsc::unbounded_channel();

        let manager = BootstrapProcManager::new(BootstrapCommand::default(), Gateway::new())
            .expect("bootstrap proc manager should be created");

        manager
            .set_launcher(Arc::new(CleanupLauncher { behavior, killed }))
            .expect("test launcher should be installed");

        (manager, killed_rx)
    }

    fn cleanup_test_config() -> BootstrapProcConfig {
        BootstrapProcConfig {
            create_rank: 0,
            client_config_override: Attrs::new(),
            proc_bind: None,
            bootstrap_command: None,
        }
    }

    // Some variants/fields are used only by the Linux-only hybrid vsock tests.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    #[derive(Clone, Copy)]
    enum RecordingBehavior {
        Succeed,
        Fail,
        Panic,
    }

    /// Records launch options and holds each launched proc's exit sender, so
    /// a test can report the proc's exit itself.
    struct RecordingLauncher {
        reachability: ProcReachability,
        behavior: RecordingBehavior,
        launched: tokio::sync::mpsc::UnboundedSender<LaunchOptions>,
        exits: std::sync::Mutex<Vec<tokio::sync::oneshot::Sender<ProcExitResult>>>,
        killed: tokio::sync::mpsc::UnboundedSender<ProcAddr>,
    }

    #[async_trait]
    impl ProcLauncher for RecordingLauncher {
        fn reachability(&self) -> ProcReachability {
            self.reachability
        }

        async fn launch(
            &self,
            _proc_id: &ProcAddr,
            opts: LaunchOptions,
        ) -> Result<LaunchResult, ProcLauncherError> {
            let _ = self.launched.send(opts);
            match self.behavior {
                RecordingBehavior::Fail => Err(ProcLauncherError::Other(
                    "recording launcher refused".into(),
                )),
                RecordingBehavior::Panic => panic!("recording launcher panicked"),
                RecordingBehavior::Succeed => {
                    let (exit_tx, exit_rx) = tokio::sync::oneshot::channel();
                    self.exits.lock().unwrap().push(exit_tx);
                    Ok(LaunchResult {
                        pid: None,
                        started_at: std::time::SystemTime::now(),
                        stdio: StdioHandling::ManagedByLauncher,
                        exit_rx,
                    })
                }
            }
        }

        async fn terminate(
            &self,
            _proc_id: &ProcAddr,
            _timeout: Duration,
        ) -> Result<(), ProcLauncherError> {
            Ok(())
        }

        async fn kill(&self, proc_id: &ProcAddr) -> Result<(), ProcLauncherError> {
            let _ = self.killed.send(proc_id.clone());
            Ok(())
        }
    }

    impl RecordingLauncher {
        fn take_exit(&self) -> tokio::sync::oneshot::Sender<ProcExitResult> {
            self.exits
                .lock()
                .unwrap()
                .pop()
                .expect("a launched proc should have an exit sender")
        }

        fn report_exit(&self) {
            let _ = self.take_exit().send(ProcExitResult {
                observed_at: Instant::now(),
                kind: ProcExitKind::Exited { code: 0 },
                stderr_tail: None,
            });
        }
    }

    // Some variants/fields are used only by the Linux-only hybrid vsock tests.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    struct HybridFixture {
        manager: BootstrapProcManager,
        launcher: Arc<RecordingLauncher>,
        launched: tokio::sync::mpsc::UnboundedReceiver<LaunchOptions>,
        killed: tokio::sync::mpsc::UnboundedReceiver<ProcAddr>,
        cleanups: tokio::sync::mpsc::UnboundedReceiver<(ProcAddr, ExitCleanup)>,
        /// Owns the gateway the manager serves ingress into.
        proc: hyperactor::Proc,
    }

    fn hybrid_fixture(
        reachability: ProcReachability,
        behavior: RecordingBehavior,
    ) -> HybridFixture {
        let (launched_tx, launched) = tokio::sync::mpsc::unbounded_channel();
        let (killed_tx, killed) = tokio::sync::mpsc::unbounded_channel();
        let (cleanup_tx, cleanups) = tokio::sync::mpsc::unbounded_channel();
        let proc = hyperactor::Proc::isolated();
        let manager = BootstrapProcManager::new(BootstrapCommand::default(), proc.gateway())
            .unwrap()
            .with_cleanup_probe(cleanup_tx);
        let launcher = Arc::new(RecordingLauncher {
            reachability,
            behavior,
            launched: launched_tx,
            exits: std::sync::Mutex::new(Vec::new()),
            killed: killed_tx,
        });
        manager.set_launcher(launcher.clone()).unwrap();
        HybridFixture {
            manager,
            launcher,
            launched,
            killed,
            cleanups,
            proc,
        }
    }

    const BOUND: Duration = Duration::from_secs(10);

    #[async_timed_test(timeout_secs = 60)]
    async fn test_exit_observed_before_host_stop_with_delayed_notification() {
        let tail = vec!["last diagnostic".to_string()];
        for (kind, message, failure) in [
            (
                ProcExitKind::Exited { code: 70 },
                "the process this actor was running on exited with non-zero code 70\nstderr tail:\nlast diagnostic",
                ProcFailure::Exited {
                    code: 70,
                    stderr_tail: tail.clone(),
                },
            ),
            (
                ProcExitKind::Signaled {
                    signal: libc::SIGKILL,
                    core_dumped: false,
                },
                "the process this actor was running on failed: Killed(sig=9)\nstderr tail:\nlast diagnostic",
                ProcFailure::Killed {
                    signal: libc::SIGKILL,
                    core_dumped: false,
                    stderr_tail: tail.clone(),
                },
            ),
        ] {
            let mut fx = hybrid_fixture(ProcReachability::Unix, RecordingBehavior::Succeed);
            let proc_id = test_proc_id("delayed-exit");
            let handle = fx
                .manager
                .spawn(
                    proc_id.clone(),
                    ChannelAddr::any(ChannelTransport::Unix),
                    cleanup_test_config(),
                )
                .await
                .unwrap();
            let result = ProcExitResult {
                observed_at: Instant::now(),
                kind,
                stderr_tail: Some(tail.clone()),
            };
            let client = fx.proc.client("stop");
            fx.manager
                .request_stop(&client, &proc_id, BOUND, "stop after observed exit")
                .await;
            fx.launcher.take_exit().send(result).unwrap();

            let status = bounded("terminal status", handle.terminal_actor_status().unwrap()).await;
            assert_eq!(
                typed_proc_failure(&status),
                (message, failure),
                "delayed publication must not relabel an earlier exit as stopped",
            );
            let stderr_tail = match handle.status() {
                ProcStatus::Stopped { stderr_tail, .. }
                | ProcStatus::Killed { stderr_tail, .. } => stderr_tail,
                other => panic!("expected a terminal process status, got {other:?}"),
            };
            assert_eq!(stderr_tail, ["last diagnostic"]);
            bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        }
    }

    async fn bounded<F: std::future::Future>(what: &str, future: F) -> F::Output {
        tokio::time::timeout(BOUND, future)
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
    }

    #[cfg(target_os = "linux")]
    fn port_addr(uds: &Path, port: u32) -> ChannelAddr {
        let mut path = uds.as_os_str().to_owned();
        path.push(format!("_{port}"));
        std::os::unix::net::SocketAddr::from_pathname(PathBuf::from(path))
            .unwrap()
            .into()
    }

    fn vm_dirs(socket_dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(socket_dir)
            .unwrap()
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("vm-"))
            })
            .collect()
    }

    #[cfg(target_os = "linux")]
    /// Delivers one envelope through the proc's backend ingress to a port on
    /// the fixture's gateway, and returns the still-open client.
    async fn deliver_through_ingress(
        proc: &hyperactor::Proc,
        uds: &Path,
    ) -> channel::ChannelTx<MessageEnvelope> {
        let client = proc.client("capture");
        let (port, mut rx) = client.open_port::<u64>();
        let dest = port.bind().port_addr().clone();
        let tx = channel::dial::<MessageEnvelope>(port_addr(uds, HybridVsockProc::BACKEND_PORT))
            .unwrap();
        tx.post(
            MessageEnvelope::serialize(
                proc.proc_addr().actor_addr("sender"),
                dest,
                &7u64,
                hyperactor_config::Flattrs::new(),
            )
            .unwrap(),
        );
        assert_eq!(bounded("ingress delivery", rx.recv()).await.unwrap(), 7);
        tx
    }

    #[cfg(target_os = "linux")]
    async fn wait_closed(tx: &channel::ChannelTx<MessageEnvelope>) {
        let mut status = tx.status().clone();
        bounded(
            "ingress client close",
            status.wait_for(|s| matches!(s, channel::TxStatus::Closed(_))),
        )
        .await
        .unwrap();
    }

    fn decode_payload(opts: &LaunchOptions) -> Bootstrap {
        Bootstrap::from_env_safe_string(&opts.bootstrap_payload).unwrap()
    }

    /// RCH-2, RCH-3 ([registry](super::reachability)):
    /// verify hybrid addresses, host routing, and readiness.
    /// Uses host Unix sockets and a recording launcher, not Firecracker.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_spawn_wiring() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let proc_id = test_proc_id("hybrid-wiring");
        let handle = fx
            .manager
            .spawn(
                proc_id.clone(),
                ChannelAddr::any(ChannelTransport::Unix),
                cleanup_test_config(),
            )
            .await
            .unwrap();
        let opts = bounded("launch", fx.launched.recv()).await.unwrap();
        let uds = opts
            .vsock_uds_path
            .clone()
            .expect("hybrid procs get a uds path");
        assert_eq!(uds.file_name().unwrap(), "v.sock");
        let vm_dir = uds.parent().unwrap();
        assert_eq!(vm_dir.parent(), fx.manager.socket_dir());
        assert!(
            vm_dir
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("vm-")
        );

        let Bootstrap::Proc {
            backend_addr,
            callback_addr,
            serve_addr,
            ..
        } = decode_payload(&opts)
        else {
            panic!("expected a proc payload");
        };
        assert_eq!(
            backend_addr,
            ChannelAddr::Vsock(VsockAddr::Native {
                cid: 2,
                port: 10000
            })
        );
        assert_eq!(
            callback_addr,
            ChannelAddr::Vsock(VsockAddr::Native {
                cid: 2,
                port: 10001
            })
        );
        assert_eq!(
            serve_addr,
            Some(ChannelAddr::Alias {
                dial_to: Box::new(ChannelAddr::Vsock(VsockAddr::Hybrid {
                    uds: uds.clone(),
                    port: 10002,
                })),
                bind_to: Box::new(ChannelAddr::Vsock(VsockAddr::Native {
                    cid: VsockAddr::CID_ANY,
                    port: 10002,
                })),
            })
        );

        let _ingress = deliver_through_ingress(&fx.proc, &uds).await;

        let reported = ChannelAddr::any(ChannelTransport::Unix);
        let agent = ActorRef::<ProcAgent>::attest(fx.proc.proc_addr().actor_addr("agent"));
        let callback = channel::dial::<(ChannelAddr, ActorRef<ProcAgent>)>(port_addr(
            &uds,
            HybridVsockProc::READINESS_PORT,
        ))
        .unwrap();
        callback.post((reported.clone(), agent));
        let mut status = handle.watch();
        bounded(
            "ready",
            status.wait_for(|s| matches!(s, ProcStatus::Ready { addr, .. } if *addr == reported)),
        )
        .await
        .unwrap();

        fx.launcher.report_exit();
        let (_, cleanup) = bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        assert_eq!(cleanup.release, Some(ReleaseOutcome::Joined));
    }

    /// RCH-5, RCH-7 ([registry](super::reachability)):
    /// exit joins readiness and message tasks, closes ingress, and removes
    /// the VM directory.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_exit_closes_listeners() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let _handle = fx
            .manager
            .spawn(
                test_proc_id("hybrid-exit"),
                ChannelAddr::any(ChannelTransport::Unix),
                cleanup_test_config(),
            )
            .await
            .unwrap();
        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .unwrap();
        let ingress = deliver_through_ingress(&fx.proc, &uds).await;

        fx.launcher.report_exit();
        let (_, cleanup) = bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        assert_eq!(
            cleanup,
            ExitCleanup {
                callback_task_joined: true,
                release: Some(ReleaseOutcome::Joined),
            }
        );
        wait_closed(&ingress).await;
        assert!(!uds.parent().unwrap().exists());
    }

    /// RCH-7 ([registry](super::reachability)):
    /// the readiness listener's path refuses connections after cleanup.
    /// No report reaches the handle; rejection is tested by
    /// `proc_handle::mark_ready_after_terminal_is_rejected`.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_callback_after_exit_is_ignored() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let handle = fx
            .manager
            .spawn(
                test_proc_id("hybrid-late-callback"),
                ChannelAddr::any(ChannelTransport::Unix),
                cleanup_test_config(),
            )
            .await
            .unwrap();
        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .unwrap();
        fx.launcher.report_exit();
        bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        let before = handle.status();
        assert!(before.is_exit());

        // The callback listener is gone: a connection to its path fails.
        let callback_path = PathBuf::from(format!(
            "{}_{}",
            uds.display(),
            HybridVsockProc::READINESS_PORT
        ));
        assert!(
            std::os::unix::net::UnixStream::connect(&callback_path).is_err(),
            "the callback listener should not accept connections after release"
        );
        assert_eq!(handle.status(), before);
    }

    /// RCH-5, RCH-7 ([registry](super::reachability)):
    /// loss of the exit sender still joins the readiness task and releases
    /// the VM resources.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_exit_sender_dropped() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let handle = fx
            .manager
            .spawn(
                test_proc_id("hybrid-exit-dropped"),
                ChannelAddr::any(ChannelTransport::Unix),
                cleanup_test_config(),
            )
            .await
            .unwrap();
        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .unwrap();
        drop(fx.launcher.take_exit());
        let (_, cleanup) = bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        assert_eq!(
            cleanup,
            ExitCleanup {
                callback_task_joined: true,
                release: Some(ReleaseOutcome::Joined),
            }
        );
        assert!(matches!(handle.status(), ProcStatus::Failed { .. }));
        assert!(!uds.parent().unwrap().exists());
    }

    /// RCH-5 ([registry](super::reachability)):
    /// a refused launch leaves no VM directory or message listener.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_launch_failure_releases_dir() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Fail);
        let result = fx
            .manager
            .spawn(
                test_proc_id("hybrid-launch-fails"),
                ChannelAddr::any(ChannelTransport::Unix),
                cleanup_test_config(),
            )
            .await;
        assert!(result.is_err());
        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .unwrap();
        assert!(vm_dirs(fx.manager.socket_dir().unwrap()).is_empty());
        assert!(
            std::os::unix::net::UnixStream::connect(PathBuf::from(format!(
                "{}_{}",
                uds.display(),
                HybridVsockProc::BACKEND_PORT
            )))
            .is_err()
        );
    }

    /// RCH-5 ([registry](super::reachability)):
    /// unwinding from a launcher panic releases the VM socket directory.
    /// This does not attest that the receive task drains or joins.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_launcher_panic_releases_dir() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Panic);
        let result = AssertUnwindSafe(fx.manager.spawn(
            test_proc_id("hybrid-launch-panics"),
            ChannelAddr::any(ChannelTransport::Unix),
            cleanup_test_config(),
        ))
        .catch_unwind()
        .await;
        let panic = result.expect_err("launcher panic must resume unwinding");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"recording launcher panicked")
        );

        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .expect("hybrid launch prepares a VM socket directory");
        assert!(!uds.parent().unwrap().exists());
        assert!(vm_dirs(fx.manager.socket_dir().unwrap()).is_empty());
    }

    /// RCH-5 ([registry](super::reachability)):
    /// cancellation drops the prepared resources.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_cancelled_spawn_releases_dir() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let proc_id = test_proc_id("hybrid-cancelled");
        let children_guard = fx.manager.children.lock().await;
        let mut spawn = Box::pin(fx.manager.spawn(
            proc_id.clone(),
            ChannelAddr::any(ChannelTransport::Unix),
            cleanup_test_config(),
        ));
        assert!(futures::poll!(&mut spawn).is_pending());
        let uds = bounded("launch", fx.launched.recv())
            .await
            .unwrap()
            .vsock_uds_path
            .unwrap();
        let ingress = deliver_through_ingress(&fx.proc, &uds).await;

        drop(spawn);
        drop(children_guard);
        assert_eq!(bounded("kill", fx.killed.recv()).await.unwrap(), proc_id);
        wait_closed(&ingress).await;
        assert!(vm_dirs(fx.manager.socket_dir().unwrap()).is_empty());
    }

    /// RCH-3 ([registry](super::reachability)):
    /// two launches cannot share their VM socket directory.
    #[cfg(target_os = "linux")]
    #[async_timed_test(timeout_secs = 60)]
    async fn test_hybrid_vsock_spawns_get_distinct_dirs() {
        let mut fx = hybrid_fixture(ProcReachability::HybridVsock, RecordingBehavior::Succeed);
        let mut dirs = Vec::new();
        for name in ["hybrid-a", "hybrid-b"] {
            fx.manager
                .spawn(
                    test_proc_id(name),
                    ChannelAddr::any(ChannelTransport::Unix),
                    cleanup_test_config(),
                )
                .await
                .unwrap();
            let uds = bounded("launch", fx.launched.recv())
                .await
                .unwrap()
                .vsock_uds_path
                .unwrap();
            dirs.push(uds.parent().unwrap().to_owned());
        }
        assert_ne!(dirs[0], dirs[1]);
        for _ in 0..2 {
            fx.launcher.report_exit();
            bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        }
    }

    /// RCH-1, RCH-7 ([registry](super::reachability)):
    /// keep the backend, prepare Unix addresses, and retain no VM directory.
    /// The readiness task finishes when the proc exits without a report.
    #[async_timed_test(timeout_secs = 60)]
    async fn test_unix_spawn_prepares_socket_addresses() {
        let mut fx = hybrid_fixture(ProcReachability::Unix, RecordingBehavior::Succeed);
        let proc_id = test_proc_id("unix-spawn");
        let host_backend = ChannelAddr::any(ChannelTransport::Unix);
        let expected_serve_addr = local_proc_addr(fx.manager.socket_dir().unwrap(), proc_id.id())
            .unwrap()
            .0;
        fx.manager
            .spawn(proc_id, host_backend.clone(), cleanup_test_config())
            .await
            .unwrap();
        let opts = bounded("launch", fx.launched.recv()).await.unwrap();
        assert_eq!(opts.vsock_uds_path, None);
        let json: serde_json::Value =
            serde_json::from_slice(&BASE64_STANDARD.decode(&opts.bootstrap_payload).unwrap())
                .unwrap();
        assert!(json["Proc"].get("serve_addr").is_some(), "{json}");
        let Bootstrap::Proc {
            backend_addr,
            callback_addr,
            serve_addr,
            ..
        } = decode_payload(&opts)
        else {
            panic!("expected a proc payload");
        };
        assert_eq!(backend_addr, host_backend);
        assert_eq!(serve_addr, Some(expected_serve_addr));
        assert!(matches!(callback_addr, ChannelAddr::Unix(_)));
        assert!(vm_dirs(fx.manager.socket_dir().unwrap()).is_empty());

        // With no callback, the callback task still ends once the proc exits.
        fx.launcher.report_exit();
        let (_, cleanup) = bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        assert_eq!(
            cleanup,
            ExitCleanup {
                callback_task_joined: true,
                release: None,
            }
        );
    }

    /// RCH-4 ([registry](super::reachability)):
    /// a Unix proc whose socket path is too long, or whose manager has no
    /// socket directory, serves over loopback TCP.
    #[async_timed_test(timeout_secs = 60)]
    async fn test_unix_spawn_without_socket_path_uses_tcp() {
        let base = tempfile::tempdir().unwrap();
        let long_dir = base.path().join("d".repeat(100));
        tokio::fs::create_dir(&long_dir).await.unwrap();

        for socket_dir in [Some(tempfile::tempdir_in(&long_dir).unwrap()), None] {
            let mut fx = hybrid_fixture(ProcReachability::Unix, RecordingBehavior::Succeed);
            fx.manager.socket_dir = socket_dir;
            let host_backend = ChannelAddr::any(ChannelTransport::Unix);
            fx.manager
                .spawn(
                    test_proc_id("unix-no-socket"),
                    host_backend.clone(),
                    cleanup_test_config(),
                )
                .await
                .unwrap();

            let opts = bounded("launch", fx.launched.recv()).await.unwrap();
            let Bootstrap::Proc {
                backend_addr,
                callback_addr,
                serve_addr,
                ..
            } = decode_payload(&opts)
            else {
                panic!("expected a proc payload");
            };
            assert_eq!(backend_addr, host_backend);
            assert!(
                matches!(serve_addr, Some(ChannelAddr::Tcp(addr)) if addr.ip().is_loopback()),
                "serve address should be loopback tcp: {serve_addr:?}"
            );
            assert!(
                matches!(callback_addr, ChannelAddr::Tcp(addr) if addr.ip().is_loopback()),
                "readiness address should be loopback tcp: {callback_addr:?}"
            );

            fx.launcher.report_exit();
            bounded("cleanup", fx.cleanups.recv()).await.unwrap();
        }
    }

    #[test]
    fn test_runtime_dir_in_skips_unusable_candidates() {
        let base = tempfile::tempdir().unwrap();
        let long_dir = base.path().join("d".repeat(100));
        std::fs::create_dir(&long_dir).unwrap();
        let missing = base.path().join("missing");
        let short = tempfile::tempdir().unwrap();

        let dir = runtime_dir_in([long_dir.clone(), missing.clone(), short.path().to_owned()])
            .expect("the short candidate should be usable");
        assert_eq!(dir.path().parent(), Some(short.path()));

        assert!(
            runtime_dir_in([long_dir, missing]).is_none(),
            "no candidate is usable: one is too long and one does not exist"
        );
    }

    #[test]
    fn test_runtime_dir_prefers_configured_socket_dir() {
        let configured = tempfile::tempdir().unwrap();
        let config = hyperactor_config::global::lock();
        let _socket_dir =
            config.override_key(SOCKET_DIR, configured.path().to_str().unwrap().to_string());

        let dir = runtime_dir().expect("the configured directory should be usable");
        assert_eq!(dir.path().parent(), Some(configured.path()));
    }

    /// RCH-4 ([registry](super::reachability)):
    /// hybrid preparation rejects long paths and releases its directory.
    /// Checks the constructor, not the manager's before-launch ordering.
    #[tokio::test]
    async fn test_hybrid_vsock_rejects_long_path() {
        let base = tempfile::tempdir().unwrap();
        let long_dir = base.path().join("d".repeat(100));
        std::fs::create_dir(&long_dir).unwrap();
        let proc = hyperactor::Proc::isolated();
        let result =
            HybridVsockProc::create(&test_proc_id("hybrid-long"), &long_dir, &proc.gateway());
        assert!(matches!(
            result,
            Err(HostError::ProcessConfigurationFailure(..))
        ));
        assert!(vm_dirs(&long_dir).is_empty());
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn cancelled_bootstrap_spawn_kills_launched_proc_before_registration() {
        let (manager, mut killed_rx) =
            manager_with_cleanup_launcher(CleanupLaunchBehavior::Succeed);

        let proc_id = test_proc_id("cancelled-bootstrap-spawn");
        // Hold the registry lock at the ownership handoff. The spawn can launch
        // the proc and arm LaunchCleanup, but it cannot register the handle.
        // Cancelling here must kill the proc and leave no registry entry.
        let _children_guard = manager.children.lock().await;
        let mut spawn = Box::pin(manager.spawn(
            proc_id.clone(),
            ChannelAddr::any(ChannelTransport::Unix),
            cleanup_test_config(),
        ));

        assert!(
            futures::poll!(&mut spawn).is_pending(),
            "spawn should wait to register the launched proc",
        );
        drop(spawn);

        assert_eq!(
            killed_rx
                .recv()
                .await
                .expect("cancelled spawn should kill the launched proc"),
            proc_id,
        );
    }

    #[async_timed_test(timeout_secs = 30)]
    async fn panicked_bootstrap_spawn_kills_proc_and_resumes_unwind() {
        let (manager, mut killed_rx) = manager_with_cleanup_launcher(CleanupLaunchBehavior::Panic);
        let proc_id = test_proc_id("panicked-bootstrap-spawn");

        let result = AssertUnwindSafe(manager.spawn(
            proc_id.clone(),
            ChannelAddr::any(ChannelTransport::Unix),
            cleanup_test_config(),
        ))
        .catch_unwind()
        .await;

        assert!(result.is_err(), "launcher panic should resume unwinding");
        assert_eq!(
            killed_rx
                .recv()
                .await
                .expect("panicked spawn should kill the launched proc"),
            proc_id,
        );
    }

    fn env_command() -> BootstrapCommand {
        BootstrapCommand {
            program: PathBuf::from("/usr/bin/env"),
            env: HashMap::from([("BOOTSTRAP_COMMAND_TEST".to_string(), "present".to_string())]),
            ..Default::default()
        }
    }

    async fn env_output(command: BootstrapCommand) -> Vec<String> {
        let output = command
            .new()
            .output()
            .await
            .expect("run env with the configured environment");
        String::from_utf8(output.stdout)
            .expect("env output should be UTF-8")
            .lines()
            .map(String::from)
            .collect()
    }

    #[tokio::test]
    async fn bootstrap_command_inherits_environment() {
        let path = std::env::var("PATH").expect("test runner should set PATH");

        let lines = env_output(env_command()).await;

        assert!(lines.contains(&"BOOTSTRAP_COMMAND_TEST=present".to_string()));
        assert!(
            lines.contains(&format!("PATH={path}")),
            "bootstrap command should inherit the spawning process's environment"
        );
    }

    #[tokio::test]
    async fn bootstrap_command_removes_inherited_environment() {
        assert!(
            std::env::var_os("PATH").is_some(),
            "test runner should set PATH"
        );

        let lines = env_output(BootstrapCommand {
            env_remove: HashSet::from(["PATH".to_string(), "BOOTSTRAP_COMMAND_TEST".to_string()]),
            ..env_command()
        })
        .await;

        assert!(
            !lines.iter().any(|line| line.starts_with("PATH=")),
            "removed variables should not be inherited"
        );
        assert!(
            lines.contains(&"BOOTSTRAP_COMMAND_TEST=present".to_string()),
            "env should take precedence over env_remove"
        );
    }

    #[tokio::test]
    async fn bootstrap_command_uses_exact_environment() {
        assert!(
            std::env::var_os("PATH").is_some(),
            "test runner should set PATH"
        );

        assert_eq!(
            env_output(BootstrapCommand {
                inherit_env: false,
                ..env_command()
            })
            .await,
            ["BOOTSTRAP_COMMAND_TEST=present"],
            "bootstrap command should use only its configured environment"
        );
    }

    struct ShutdownFlushProbe {
        gateway: Gateway,
        expected_location: Location,
        flushed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl MailboxSender for ShutdownFlushProbe {
        fn post_unchecked(
            &self,
            _envelope: MessageEnvelope,
            _return_handle: PortHandle<Undeliverable<MessageEnvelope>>,
        ) {
        }

        async fn flush(&self) -> Result<(), anyhow::Error> {
            assert_eq!(
                self.gateway.default_location(),
                self.expected_location,
                "shutdown transports must remain live while the root proc flushes"
            );
            self.flushed.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_host_shutdown_flushes_before_joining_frontend() {
        let relay_gateway = Gateway::new();
        let mut relay = relay_gateway
            .serve_duplex(ChannelAddr::any(ChannelTransport::Unix))
            .unwrap();
        let relay_addr = relay_gateway.default_location().addr().clone();

        let gateway = Gateway::isolated();
        let mut first = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        let first_location = gateway.default_location();
        let frontend = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        let frontend_location = gateway.default_location();
        assert_ne!(first_location, frontend_location);
        let via = gateway.serve_via(relay_addr).await.unwrap();
        let via_location = gateway.default_location();
        assert!(via_location.as_via().is_some());

        let proc = Proc::builder()
            .proc_id(ProcId::instance(Label::strip("shutdown_flush_probe")))
            .shared_gateway(gateway.clone())
            .build()
            .unwrap();
        let flushed = Arc::new(AtomicBool::new(false));
        let probe_id = proc
            .proc_addr()
            .actor_addr("shutdown_flush_probe")
            .id()
            .clone();
        assert!(proc.muxer().bind(
            probe_id,
            ShutdownFlushProbe {
                gateway: gateway.clone(),
                expected_location: via_location,
                flushed: flushed.clone(),
            }
        ));

        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(HostShutdownHandles::new(frontend, Some(via)))
            .unwrap();
        let shutdown = HostShutdownHandle {
            rx,
            exit_on_shutdown: false,
        };

        shutdown
            .stop_and_join_after_drain(async {
                proc.flush().await.expect("flush probe should succeed");
            })
            .await;

        assert!(flushed.load(Ordering::SeqCst));
        assert_eq!(gateway.default_location(), first_location);

        first.stop("test complete");
        first.join().await.unwrap();
        relay.stop("test complete");
        relay.join().await.unwrap();
    }

    #[tokio::test]
    async fn test_cancelled_pre_join_stops_frontend() {
        let gateway = Gateway::isolated();
        let mut first = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        let first_location = gateway.default_location();
        let frontend = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        assert_ne!(gateway.default_location(), first_location);

        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(HostShutdownHandles::new(frontend, None)).unwrap();
        let shutdown = HostShutdownHandle {
            rx,
            exit_on_shutdown: false,
        };
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let shutdown_task = tokio::spawn(shutdown.stop_and_join_after_drain(async move {
            entered_tx
                .send(())
                .expect("pre-join notification receiver must remain live");
            future::pending::<()>().await;
        }));

        entered_rx
            .await
            .expect("pre-join future must signal before cancellation");
        shutdown_task.abort();
        assert!(
            shutdown_task
                .await
                .expect_err("aborted join task must report cancellation")
                .is_cancelled()
        );
        assert_eq!(gateway.default_location(), first_location);

        first.stop("test complete");
        first.join().await.unwrap();
    }

    #[tokio::test]
    async fn test_dropped_shutdown_receiver_stops_frontend() {
        let gateway = Gateway::isolated();
        let mut first = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        let first_location = gateway.default_location();
        let frontend = gateway
            .serve(ChannelAddr::any(ChannelTransport::Local))
            .unwrap();
        assert_ne!(gateway.default_location(), first_location);

        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(HostShutdownHandles::new(frontend, None)).unwrap();
        drop(rx);
        assert_eq!(gateway.default_location(), first_location);

        first.stop("test complete");
        first.join().await.unwrap();
    }

    #[tokio::test]
    async fn test_host_bootstrap_ready_callback() {
        let host_addr = ChannelAddr::any(ChannelTransport::Unix);
        let ready = HostBootstrapReady::new(host_addr).expect("open readiness callback");
        let callback_addr = ready.callback_addr();
        let sender = tokio::spawn(async move {
            channel::dial(callback_addr)
                .expect("dial readiness callback")
                .send(())
                .await
                .expect("send readiness callback");
        });

        ready.wait().await.expect("receive readiness callback");
        sender.await.expect("readiness sender task");
    }

    #[tokio::test]
    async fn test_host_bootstrap_ready_times_out_without_callback() {
        let config = hyperactor_config::global::lock();
        let _timeout = config.override_key(
            hyperactor::config::HOST_SPAWN_READY_TIMEOUT,
            Duration::from_millis(20),
        );
        let host_addr = ChannelAddr::any(ChannelTransport::Unix);
        let ready = HostBootstrapReady::new(host_addr).expect("open readiness callback");

        let error = ready
            .wait()
            .await
            .expect_err("missing callback must fail closed");
        assert!(
            error.to_string().contains("did not become ready"),
            "unexpected readiness error: {error:#}"
        );
    }

    #[test]
    fn test_bootstrap_payload_serve_addr_roundtrip() {
        let alias = ChannelAddr::Alias {
            dial_to: Box::new(ChannelAddr::Vsock(VsockAddr::Hybrid {
                uds: "/run/vm/v.sock".into(),
                port: 10002,
            })),
            bind_to: Box::new(ChannelAddr::Vsock(VsockAddr::Native {
                cid: VsockAddr::CID_ANY,
                port: 10002,
            })),
        };
        for serve_addr in [Some(alias), None] {
            let value = Bootstrap::Proc {
                proc_id: test_proc_id("serve_addr_0"),
                backend_addr: ChannelAddr::Vsock(VsockAddr::Native {
                    cid: 2,
                    port: 10000,
                }),
                callback_addr: ChannelAddr::Vsock(VsockAddr::Native {
                    cid: 2,
                    port: 10001,
                }),
                socket_dir_path: Some(PathBuf::from("notexist")),
                config: None,
                serve_addr: serve_addr.clone(),
            };
            let json = serde_json::to_value(&value).unwrap();
            assert_eq!(
                json["Proc"].get("serve_addr").is_some(),
                serve_addr.is_some(),
                "serve_addr is serialized only when present: {json}"
            );
            let round =
                Bootstrap::from_env_safe_string(&value.to_env_safe_string().unwrap()).unwrap();
            let Bootstrap::Proc {
                serve_addr: decoded,
                ..
            } = round
            else {
                panic!("expected Proc");
            };
            assert_eq!(decoded, serve_addr);
        }
    }

    #[test]
    fn test_proc_serve_addr() {
        let dir = tempfile::tempdir().unwrap();
        let proc_id = test_proc_id("serve_addr_1");
        let given = ChannelAddr::Vsock(VsockAddr::Native {
            cid: VsockAddr::CID_ANY,
            port: 10002,
        });
        assert_eq!(
            proc_serve_addr(Some(given.clone()), Some(dir.path()), proc_id.id()).unwrap(),
            given
        );
        assert_eq!(
            proc_serve_addr(None, Some(dir.path()), proc_id.id()).unwrap(),
            local_proc_addr(dir.path(), proc_id.id()).unwrap().0
        );
        assert!(proc_serve_addr(None, None, proc_id.id()).is_err());
    }

    #[test]
    fn test_bootstrap_mode_env_string_none_config_proc() {
        let value = Bootstrap::Proc {
            proc_id: test_proc_id("foo_0"),
            backend_addr: ChannelAddr::any(ChannelTransport::Tcp(TcpMode::Localhost)),
            callback_addr: ChannelAddr::any(ChannelTransport::Unix),
            socket_dir_path: Some(PathBuf::from("notexist")),
            config: None,
            serve_addr: None,
        };

        let safe = value.to_env_safe_string().unwrap();
        let round = Bootstrap::from_env_safe_string(&safe).unwrap();

        // Re-encode and compare: deterministic round-trip of the
        // wire format.
        let safe2 = round.to_env_safe_string().unwrap();
        assert_eq!(safe, safe2, "env-safe round-trip should be stable");

        // Sanity: the decoded variant is what we expect.
        match round {
            Bootstrap::Proc { config: None, .. } => {}
            other => panic!("expected Proc with None config, got {:?}", other),
        }
    }

    #[test]
    fn test_bootstrap_mode_env_string_none_config_host() {
        let value = Bootstrap::Host {
            addr: ProcAddr::instance(
                ChannelAddr::any(ChannelTransport::Unix),
                crate::host::SERVICE_PROC_NAME,
            ),
            callback_addr: ChannelAddr::any(ChannelTransport::Unix),
            command: None,
            config: None,
            exit_on_shutdown: false,
        };

        let safe = value.to_env_safe_string().unwrap();
        let round = Bootstrap::from_env_safe_string(&safe).unwrap();

        // Wire-format round-trip should be identical.
        let safe2 = round.to_env_safe_string().unwrap();
        assert_eq!(safe, safe2);

        // Sanity: decoded variant is Host with None config.
        match round {
            Bootstrap::Host { config: None, .. } => {}
            other => panic!("expected Host with None config, got {:?}", other),
        }
    }

    #[test]
    fn test_bootstrap_mode_env_string_invalid() {
        // Not valid base64
        assert!(Bootstrap::from_env_safe_string("!!!").is_err());
    }

    #[test]
    fn test_bootstrap_config_snapshot_roundtrip() {
        // Build a small, distinctive Attrs snapshot.
        let mut attrs = Attrs::new();
        attrs[MESH_TAIL_LOG_LINES] = 123;
        attrs[MESH_BOOTSTRAP_ENABLE_PDEATHSIG] = false;

        let socket_dir = runtime_dir().unwrap();

        // Proc case
        {
            let original = Bootstrap::Proc {
                proc_id: test_proc_id("foo_42"),
                backend_addr: ChannelAddr::any(ChannelTransport::Unix),
                callback_addr: ChannelAddr::any(ChannelTransport::Unix),
                config: Some(attrs.clone()),
                socket_dir_path: Some(socket_dir.path().to_owned()),
                serve_addr: None,
            };
            let env_str = original.to_env_safe_string().expect("encode bootstrap");
            let decoded = Bootstrap::from_env_safe_string(&env_str).expect("decode bootstrap");
            match &decoded {
                Bootstrap::Proc { config, .. } => {
                    let cfg = config.as_ref().expect("expected Some(attrs)");
                    assert_eq!(cfg[MESH_TAIL_LOG_LINES], 123);
                    assert!(!cfg[MESH_BOOTSTRAP_ENABLE_PDEATHSIG]);
                }
                other => panic!("unexpected variant after roundtrip: {:?}", other),
            }
        }

        // Host case
        {
            let original = Bootstrap::Host {
                addr: ProcAddr::instance(
                    ChannelAddr::any(ChannelTransport::Unix),
                    crate::host::SERVICE_PROC_NAME,
                ),
                callback_addr: ChannelAddr::any(ChannelTransport::Unix),
                command: None,
                config: Some(attrs.clone()),
                exit_on_shutdown: false,
            };
            let env_str = original.to_env_safe_string().expect("encode bootstrap");
            let decoded = Bootstrap::from_env_safe_string(&env_str).expect("decode bootstrap");
            match &decoded {
                Bootstrap::Host { config, .. } => {
                    let cfg = config.as_ref().expect("expected Some(attrs)");
                    assert_eq!(cfg[MESH_TAIL_LOG_LINES], 123);
                    assert!(!cfg[MESH_BOOTSTRAP_ENABLE_PDEATHSIG]);
                }
                other => panic!("unexpected variant after roundtrip: {:?}", other),
            }
        }
    }

    #[tokio::test]
    async fn test_v1_child_logging() {
        use hyperactor::channel;
        use hyperactor::mailbox::BoxedMailboxSender;
        use hyperactor::mailbox::DialMailboxRouter;
        use hyperactor::mailbox::MailboxServer;
        use hyperactor::proc::Proc;

        use crate::bootstrap::BOOTSTRAP_LOG_CHANNEL;
        use crate::logging::LogClientActor;
        use crate::logging::LogClientMessageClient;
        use crate::logging::LogForwardActor;
        use crate::logging::LogMessage;
        use crate::logging::OutputTarget;
        use crate::logging::test_tap;

        let router = DialMailboxRouter::new();
        let (proc_addr, proc_rx) =
            channel::serve(ChannelAddr::any(ChannelTransport::Unix)).unwrap();
        let proc = Proc::configured(
            test_proc_id("client_0"),
            BoxedMailboxSender::new(router.clone()),
        );
        proc.clone().serve(proc_rx);
        let proc_ref: ProcAddr = test_proc_id("client_0");
        router.bind(proc_ref, proc_addr.clone());
        let client = proc.client("client");

        let (tap_tx, mut tap_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        test_tap::install(tap_tx);

        let log_channel = ChannelAddr::any(ChannelTransport::Unix);
        // SAFETY: unit-test scoped env var
        unsafe {
            std::env::set_var(BOOTSTRAP_LOG_CHANNEL, log_channel.to_string());
        }

        // Spawn the log client and disable aggregation (immediate
        // print + tap push).
        let log_client_actor = LogClientActor::new((), &ActorEnvironment::default())
            .await
            .unwrap();
        let log_client: ActorRef<LogClientActor> = proc.spawn(log_client_actor).bind();
        log_client.set_aggregate(&client, None).await.unwrap();

        // Spawn the forwarder in this proc (it will serve
        // BOOTSTRAP_LOG_CHANNEL).
        let log_forwarder_actor =
            LogForwardActor::new(log_client.clone(), &ActorEnvironment::default())
                .await
                .unwrap();
        let _log_forwarder: ActorRef<LogForwardActor> = proc.spawn(log_forwarder_actor).bind();

        // Dial the channel but don't post until we know the forwarder
        // is receiving.
        let tx = channel::dial::<LogMessage>(log_channel.clone()).unwrap();

        // Send a fake log message as if it came from the proc
        // manager's writer.
        tx.post(LogMessage::Log {
            hostname: "testhost".into(),
            proc_id: "testproc[0]".into(),
            output_target: OutputTarget::Stdout,
            payload: wirevalue::Any::serialize(&"hello from child".to_string()).unwrap(),
        });

        // Assert we see it via the tap.
        let line = tokio::time::timeout(Duration::from_secs(2), tap_rx.recv())
            .await
            .expect("timed out waiting for log line")
            .expect("tap channel closed unexpectedly");
        assert!(
            line.contains("hello from child"),
            "log line did not appear via LogClientActor; got: {line}"
        );
    }

    mod proc_handle {

        use std::sync::Arc;
        use std::time::Duration;

        use async_trait::async_trait;
        use hyperactor::ActorRef;
        use hyperactor::ProcAddr;
        use hyperactor::testing::ids::test_proc_id;

        use super::super::*;
        use crate::host::ProcHandle;
        use crate::proc_launcher::LaunchOptions;
        use crate::proc_launcher::LaunchResult;
        use crate::proc_launcher::ProcLauncher;
        use crate::proc_launcher::ProcLauncherError;
        use crate::supervision::ProcFailure;
        use crate::supervision::typed_proc_failure;

        /// A test launcher that panics on any method call.
        ///
        /// This is used by unit tests that only exercise status
        /// transitions on `BootstrapProcHandle` without actually
        /// launching or terminating processes. If any launcher method
        /// is called, the test will panic—indicating an unexpected
        /// code path.
        struct TestProcLauncher;

        #[async_trait]
        impl ProcLauncher for TestProcLauncher {
            async fn launch(
                &self,
                _proc_id: &ProcAddr,
                _opts: LaunchOptions,
            ) -> Result<LaunchResult, ProcLauncherError> {
                panic!("TestProcLauncher::launch should not be called in unit tests");
            }

            async fn terminate(
                &self,
                _proc_id: &ProcAddr,
                _timeout: Duration,
            ) -> Result<(), ProcLauncherError> {
                panic!("TestProcLauncher::terminate should not be called in unit tests");
            }

            async fn kill(&self, _proc_id: &ProcAddr) -> Result<(), ProcLauncherError> {
                panic!("TestProcLauncher::kill should not be called in unit tests");
            }
        }

        // Helper: build a ProcHandle for state-transition unit tests.
        //
        // This creates a handle with a no-op test launcher. The
        // launcher will panic if any of its methods are called,
        // ensuring tests only exercise status transitions and not
        // actual process lifecycle.
        fn handle_for_test() -> BootstrapProcHandle {
            let proc_id: ProcAddr = test_proc_id("0");
            let launcher: Arc<dyn ProcLauncher> = Arc::new(TestProcLauncher);
            BootstrapProcHandle::new(proc_id, Arc::downgrade(&launcher))
        }

        #[tokio::test]
        async fn starting_to_running_ok() {
            let h = handle_for_test();
            assert!(matches!(h.status(), ProcStatus::Starting));
            let child_started_at = std::time::SystemTime::now();
            assert!(h.mark_running(child_started_at));
            match h.status() {
                ProcStatus::Running { started_at } => {
                    assert_eq!(started_at, child_started_at);
                }
                other => panic!("expected Running, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn running_to_stopping_to_stopped_ok() {
            let h = handle_for_test();
            let child_started_at = std::time::SystemTime::now();
            assert!(h.mark_running(child_started_at));
            assert!(h.mark_stopping());
            assert!(matches!(h.status(), ProcStatus::Stopping { .. }));
            assert!(h.mark_stopped(0, Vec::new()));
            assert!(matches!(
                h.status(),
                ProcStatus::Stopped { exit_code: 0, .. }
            ));
        }

        #[tokio::test]
        async fn running_to_killed_ok() {
            let h = handle_for_test();
            let child_started_at = std::time::SystemTime::now();
            assert!(h.mark_running(child_started_at));
            assert!(h.mark_killed(9, true, vec!["signal diagnostic".to_string()]));
            assert!(matches!(
                h.status(),
                ProcStatus::Killed {
                    signal: 9,
                    core_dumped: true,
                    stderr_tail,
                } if stderr_tail == ["signal diagnostic"]
            ));
        }

        #[tokio::test]
        async fn running_to_failed_ok() {
            let h = handle_for_test();
            let child_started_at = std::time::SystemTime::now();
            assert!(h.mark_running(child_started_at));
            assert!(h.mark_failed("bootstrap error"));
            match h.status() {
                ProcStatus::Failed { reason } => {
                    assert_eq!(reason, "bootstrap error");
                }
                other => panic!("expected Failed(\"bootstrap error\"), got {other:?}"),
            }
        }

        #[tokio::test]
        async fn illegal_transitions_are_rejected() {
            let h = handle_for_test();
            let child_started_at = std::time::SystemTime::now();
            // Starting -> Running is fine; second Running should be rejected.
            assert!(h.mark_running(child_started_at));
            assert!(!h.mark_running(std::time::SystemTime::now()));
            assert!(matches!(h.status(), ProcStatus::Running { .. }));
            // Once Stopped, we can't go to Running/Killed/Failed/etc.
            assert!(h.mark_stopping());
            assert!(h.mark_stopped(0, Vec::new()));
            assert!(!h.mark_running(child_started_at));
            assert!(!h.mark_killed(9, false, Vec::new()));
            assert!(!h.mark_failed("nope"));

            assert!(matches!(
                h.status(),
                ProcStatus::Stopped { exit_code: 0, .. }
            ));
        }

        /// RCH-7 ([registry](super::super::reachability)):
        /// readiness cannot replace Stopped, Killed, or Failed status.
        #[tokio::test]
        async fn mark_ready_after_terminal_is_rejected() {
            let terminal_transitions: [fn(&BootstrapProcHandle) -> bool; 3] = [
                |h| {
                    assert!(h.mark_stopping());
                    h.mark_stopped(0, Vec::new())
                },
                |h| h.mark_killed(9, false, Vec::new()),
                |h| h.mark_failed("test failure"),
            ];
            for finish in terminal_transitions {
                let h = handle_for_test();
                assert!(h.mark_running(SystemTime::now()));
                assert!(finish(&h));
                let before = h.status();
                assert!(before.is_exit());

                let proc_id = <BootstrapProcHandle as ProcHandle>::proc_addr(&h);
                let agent =
                    ActorRef::attest(proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME));
                assert!(!h.mark_ready(ChannelAddr::any(ChannelTransport::Unix), agent));
                assert_eq!(h.status(), before);
            }
        }

        #[tokio::test]
        async fn transitions_from_ready_are_legal() {
            let h = handle_for_test();
            let addr = ChannelAddr::any(ChannelTransport::Unix);
            // Mark Running.
            let t0 = std::time::SystemTime::now();
            assert!(h.mark_running(t0));
            // Build a consistent AgentRef for Ready using the
            // handle's ProcAddr.
            let proc_id = <BootstrapProcHandle as ProcHandle>::proc_addr(&h);
            let actor_id = proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME);
            let agent_ref: ActorRef<ProcAgent> = ActorRef::attest(actor_id);
            // Ready -> Stopping -> Stopped should be legal.
            assert!(h.mark_ready(addr, agent_ref));
            assert!(h.mark_stopping());
            assert!(h.mark_stopped(0, Vec::new()));
        }

        #[tokio::test]
        async fn ready_to_killed_is_legal() {
            let h = handle_for_test();
            let addr = ChannelAddr::any(ChannelTransport::Unix);
            // Starting -> Running
            let t0 = std::time::SystemTime::now();
            assert!(h.mark_running(t0));
            // Build a consistent AgentRef for Ready using the
            // handle's ProcAddr.
            let proc_id = <BootstrapProcHandle as ProcHandle>::proc_addr(&h);
            let actor_id = proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME);
            let agent: ActorRef<ProcAgent> = ActorRef::attest(actor_id);
            // Running -> Ready
            assert!(h.mark_ready(addr, agent));
            // Ready -> Killed
            assert!(h.mark_killed(9, false, Vec::new()));
        }

        #[tokio::test]
        async fn mark_failed_from_stopping_is_allowed() {
            let h = handle_for_test();

            // Drive Starting -> Stopping.
            assert!(h.mark_stopping(), "precondition: to Stopping");

            // Now allow Stopping -> Failed.
            assert!(
                h.mark_failed("boom"),
                "mark_failed() should succeed from Stopping"
            );
            match h.status() {
                ProcStatus::Failed { reason } => assert_eq!(reason, "boom"),
                other => panic!("expected Failed(\"boom\"), got {other:?}"),
            }
        }

        /// An exit before the host begins stopping the proc is a failure, in
        /// the managed mesh's wording, also if the host stops it afterward.
        #[tokio::test]
        async fn terminal_actor_status_reports_exit_before_host_stop_as_failure() {
            let h = handle_for_test();
            assert!(h.mark_running(SystemTime::now()));
            let status = h
                .terminal_actor_status()
                .expect("bootstrap handles observe their proc's exit");
            assert!(h.mark_stopped(70, Vec::new()));
            assert_eq!(
                typed_proc_failure(&status.await),
                (
                    "the process this actor was running on exited with non-zero code 70",
                    ProcFailure::Exited {
                        code: 70,
                        stderr_tail: vec![],
                    },
                )
            );

            let h = handle_for_test();
            assert!(h.mark_running(SystemTime::now()));
            assert!(h.mark_killed(libc::SIGKILL, false, Vec::new()));
            h.record_host_stop();
            assert_eq!(
                typed_proc_failure(&h.terminal_actor_status().unwrap().await),
                (
                    "the process this actor was running on failed: Killed(sig=9)",
                    ProcFailure::Killed {
                        signal: libc::SIGKILL,
                        core_dumped: false,
                        stderr_tail: vec![],
                    },
                )
            );
        }

        /// An exit after the host began stopping the proc reads as a clean
        /// stop, also when the proc ended by a signal.
        #[tokio::test]
        async fn terminal_actor_status_reports_exit_after_host_stop_as_stopped() {
            let h = handle_for_test();
            assert!(h.mark_running(SystemTime::now()));
            h.record_host_stop();
            assert!(h.mark_killed(libc::SIGKILL, false, Vec::new()));
            assert_eq!(
                h.terminal_actor_status().unwrap().await,
                ActorStatus::Stopped(
                    "the process this actor was running on was stopped: Killed(sig=9)".to_string()
                )
            );

            let h = handle_for_test();
            assert!(h.mark_running(SystemTime::now()));
            h.record_host_stop();
            assert!(h.mark_stopped(0, Vec::new()));
            assert_eq!(
                h.terminal_actor_status().unwrap().await,
                ActorStatus::Stopped("process exited cleanly".to_string())
            );
        }
    }

    /// A test launcher that panics on any method call.
    ///
    /// This is used by unit tests that only exercise status
    /// transitions on `BootstrapProcHandle` without actually
    /// launching or terminating processes.
    struct TestLauncher;

    #[async_trait::async_trait]
    impl crate::proc_launcher::ProcLauncher for TestLauncher {
        async fn launch(
            &self,
            _proc_id: &ProcAddr,
            _opts: crate::proc_launcher::LaunchOptions,
        ) -> Result<crate::proc_launcher::LaunchResult, crate::proc_launcher::ProcLauncherError>
        {
            panic!("TestLauncher::launch should not be called in unit tests");
        }

        async fn terminate(
            &self,
            _proc_id: &ProcAddr,
            _timeout: std::time::Duration,
        ) -> Result<(), crate::proc_launcher::ProcLauncherError> {
            panic!("TestLauncher::terminate should not be called in unit tests");
        }

        async fn kill(
            &self,
            _proc_id: &ProcAddr,
        ) -> Result<(), crate::proc_launcher::ProcLauncherError> {
            panic!("TestLauncher::kill should not be called in unit tests");
        }
    }

    fn test_handle(proc_id: ProcAddr) -> BootstrapProcHandle {
        let launcher: std::sync::Arc<dyn crate::proc_launcher::ProcLauncher> =
            std::sync::Arc::new(TestLauncher);
        BootstrapProcHandle::new(proc_id, std::sync::Arc::downgrade(&launcher))
    }

    #[tokio::test]
    async fn watch_notifies_on_status_changes() {
        let proc_id = test_proc_id("1");
        let handle = test_handle(proc_id);
        let mut rx = handle.watch();

        // Starting -> Running
        let now = std::time::SystemTime::now();
        assert!(handle.mark_running(now));
        rx.changed().await.ok(); // Observe the transition.
        match &*rx.borrow() {
            ProcStatus::Running { started_at } => {
                assert_eq!(*started_at, now);
            }
            s => panic!("expected Running, got {s:?}"),
        }

        // Running -> Stopped
        assert!(handle.mark_stopped(0, Vec::new()));
        rx.changed().await.ok(); // Observe the transition.
        assert!(matches!(
            &*rx.borrow(),
            ProcStatus::Stopped { exit_code: 0, .. }
        ));
    }

    #[tokio::test]
    async fn ready_errs_if_process_exits_before_running() {
        let proc_id =
            test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "early-exit");
        let handle = test_handle(proc_id);

        // Simulate the exit monitor doing its job directly here.
        // (Equivalent outcome: terminal state before Running.)
        assert!(handle.mark_stopped(7, Vec::new()));

        // `ready()` should return Err with the terminal status.
        match handle.ready_inner().await {
            Ok(()) => panic!("ready() unexpectedly succeeded"),
            Err(ReadyError::Terminal(ProcStatus::Stopped { exit_code, .. })) => {
                assert_eq!(exit_code, 7)
            }
            Err(other) => panic!("expected Stopped(7), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn status_unknown_proc_is_none() {
        let manager = BootstrapProcManager::new(
            BootstrapCommand {
                program: PathBuf::from("/bin/true"),
                ..Default::default()
            },
            Gateway::new(),
        )
        .unwrap();
        let unknown = test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "nope");
        assert!(manager.status(&unknown).await.is_none());
    }

    #[tokio::test]
    async fn handle_ready_allows_waiters() {
        let proc_id = test_proc_id("42");
        let handle = test_handle(proc_id.clone());

        let started_at = std::time::SystemTime::now();
        assert!(handle.mark_running(started_at));

        let actor_id = proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME);
        let agent_ref: ActorRef<ProcAgent> = ActorRef::attest(actor_id);

        // Pick any addr to carry in Ready (what the child would have
        // called back with).
        let ready_addr = ChannelAddr::any(ChannelTransport::Unix);

        // Stamp Ready and assert ready().await unblocks.
        assert!(handle.mark_ready(ready_addr.clone(), agent_ref));
        handle
            .ready_inner()
            .await
            .expect("ready_inner() should complete after Ready");

        // Sanity-check the Ready fields we control
        // (started_at/addr).
        match handle.status() {
            ProcStatus::Ready {
                started_at: t,
                addr: a,
                ..
            } => {
                assert_eq!(t, started_at);
                assert_eq!(a, ready_addr);
            }
            other => panic!("expected Ready, got {other:?}"),
        }
    }

    #[test]
    fn display_running_includes_uptime() {
        let started_at = std::time::SystemTime::now() - Duration::from_secs(42);
        let st = ProcStatus::Running { started_at };

        let s = format!("{}", st);
        assert!(s.contains("Running"));
        assert!(s.contains("42s"));
    }

    #[test]
    fn display_ready_includes_addr() {
        let started_at = std::time::SystemTime::now() - Duration::from_secs(5);
        let addr = ChannelAddr::any(ChannelTransport::Unix);
        let agent = ActorRef::attest(
            test_proc_id_with_addr(addr.clone(), "proc")
                .actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME),
        );

        let st = ProcStatus::Ready {
            started_at,
            addr: addr.clone(),
            agent,
        };

        let s = format!("{}", st);
        assert!(s.contains(&addr.to_string())); // addr
        assert!(s.contains("Ready"));
    }

    #[test]
    fn display_stopped_includes_exit_code() {
        let st = ProcStatus::Stopped {
            exit_code: 7,
            stderr_tail: Vec::new(),
        };
        let s = format!("{}", st);
        assert!(s.contains("Stopped"));
        assert!(s.contains("7"));
    }

    #[test]
    fn display_other_variants_does_not_panic() {
        let samples = vec![
            ProcStatus::Starting,
            ProcStatus::Stopping {
                started_at: std::time::SystemTime::now(),
            },
            ProcStatus::Ready {
                started_at: std::time::SystemTime::now(),
                addr: ChannelAddr::any(ChannelTransport::Unix),
                agent: ActorRef::attest(
                    test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "x")
                        .actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME),
                ),
            },
            ProcStatus::Killed {
                signal: 9,
                core_dumped: false,
                stderr_tail: vec![],
            },
            ProcStatus::Failed {
                reason: "boom".into(),
            },
        ];

        for st in samples {
            let _ = format!("{}", st); // Just make sure it doesn't panic.
        }
    }

    #[tokio::test]
    async fn proc_handle_ready_ok_through_trait() {
        let proc_id =
            test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "ph-ready-ok");
        let handle = test_handle(proc_id.clone());

        // Starting -> Running
        let t0 = std::time::SystemTime::now();
        assert!(handle.mark_running(t0));

        // Synthesize Ready data
        let addr = ChannelAddr::any(ChannelTransport::Unix);
        let agent: ActorRef<ProcAgent> =
            ActorRef::attest(proc_id.actor_addr(crate::proc_agent::PROC_AGENT_ACTOR_NAME));
        assert!(handle.mark_ready(addr, agent));

        // Call the trait method (not ready_inner).
        let r = <BootstrapProcHandle as ProcHandle>::ready(&handle).await;
        assert!(r.is_ok(), "expected Ok(()), got {r:?}");
    }

    #[tokio::test]
    async fn proc_handle_wait_returns_terminal_status() {
        let proc_id = test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "ph-wait");
        let handle = test_handle(proc_id);

        // Drive directly to a terminal state before calling wait()
        assert!(handle.mark_stopped(0, Vec::new()));

        // Call the trait method (not wait_inner)
        let st = <BootstrapProcHandle as ProcHandle>::wait(&handle)
            .await
            .expect("wait should return Ok(terminal)");

        match st {
            ProcStatus::Stopped { exit_code, .. } => assert_eq!(exit_code, 0),
            other => panic!("expected Stopped(0), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn ready_wrapper_maps_terminal_to_trait_error() {
        let proc_id = test_proc_id_with_addr(ChannelAddr::any(ChannelTransport::Unix), "wrap");
        let handle = test_handle(proc_id);

        assert!(handle.mark_stopped(7, Vec::new()));

        match <BootstrapProcHandle as ProcHandle>::ready(&handle).await {
            Ok(()) => panic!("expected Err"),
            Err(HostReadyError::Terminal(ProcStatus::Stopped { exit_code, .. })) => {
                assert_eq!(exit_code, 7);
            }
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }

    /// Create a ProcAddr and a host **backend_addr** channel that the
    /// bootstrap child proc will dial to attach its mailbox to the
    /// host.
    ///
    /// - `proc_id`: logical identity for the child proc (pure name;
    ///   not an OS pid).
    /// - `backend_addr`: a mailbox address served by the **parent
    ///   (host) proc** here; the spawned bootstrap process dials this
    ///   so its messages route via the host.
    #[cfg(fbcode_build)]
    async fn make_proc_id_and_backend_addr(
        instance: &hyperactor::Client,
        _tag: &str,
    ) -> (ProcAddr, ChannelAddr) {
        // Serve a Unix channel as the "backend_addr" and hook it into
        // this test proc.
        let (backend_addr, rx) = channel::serve(ChannelAddr::any(ChannelTransport::Unix)).unwrap();

        // Route messages arriving on backend_addr into this test
        // proc's mailbox so the bootstrap child can reach the host
        // router.
        hyperactor::mailbox::MailboxServer::serve(instance.proc().clone(), rx);

        // We return an arbitrary (but unbound!) unix direct proc id here;
        // it is okay, as we're not testing connectivity.
        let proc_id = test_proc_id_with_addr(ChannelTransport::Unix.any(), "proc");
        (proc_id, backend_addr)
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn bootstrap_handle_terminate_graceful() {
        // Create a root direct-addressed proc + client instance.
        let root =
            hyperactor::Proc::direct(ChannelTransport::Unix.any(), "root".to_string()).unwrap();
        let instance = root.client("client");

        let mgr = BootstrapProcManager::new(BootstrapCommand::test(), root.gateway()).unwrap();
        let (proc_id, backend_addr) = make_proc_id_and_backend_addr(&instance, "t_term").await;
        let handle = mgr
            .spawn(
                proc_id.clone(),
                backend_addr.clone(),
                BootstrapProcConfig {
                    create_rank: 0,
                    client_config_override: Attrs::new(),
                    proc_bind: None,
                    bootstrap_command: None,
                },
            )
            .await
            .expect("spawn bootstrap child");

        handle.ready().await.expect("ready");

        let deadline = Duration::from_secs(2);
        match tokio::time::timeout(
            deadline * 2,
            handle.terminate(&instance, deadline, "test terminate"),
        )
        .await
        {
            Err(_) => panic!("terminate() future hung"),
            Ok(Ok(st)) => {
                match st {
                    ProcStatus::Stopped { exit_code, .. } => {
                        // child called exit(0) on SIGTERM
                        assert_eq!(exit_code, 0, "expected clean exit; got {exit_code}");
                    }
                    ProcStatus::Killed { signal, .. } => {
                        // If the child didn't trap SIGTERM, we'd see
                        // SIGTERM (15) here and indeed, this is what
                        // we see. Since we call
                        // `hyperactor::initialize_with_current_runtime();`
                        // we seem unable to trap `SIGTERM` and
                        // instead folly intercepts:
                        // [0] *** Aborted at 1758850539 (Unix time, try 'date -d @1758850539') ***
                        // [0] *** Signal 15 (SIGTERM) (0x3951c00173692) received by PID 1527420 (pthread TID 0x7f803de66cc0) (linux TID 1527420) (maybe from PID 1521298, UID 234780) (code: 0), stack trace: ***
                        // [0]     @ 000000000000e713 folly::symbolizer::(anonymous namespace)::innerSignalHandler(int, siginfo_t*, void*)
                        // [0]                        ./fbcode/folly/debugging/symbolizer/SignalHandler.cpp:485
                        // It gets worse. When run with
                        // '@fbcode//mode/dev-nosan' it terminates
                        // with a SEGFAULT (metamate says this is a
                        // well known issue at Meta). So, TL;DR I
                        // restore default `SIGTERM` handling after
                        // the test exe has called
                        // `initialize_with_runtime`.
                        assert_eq!(signal, libc::SIGTERM, "expected SIGTERM; got {signal}");
                    }
                    other => panic!("expected Stopped or Killed(SIGTERM); got {other:?}"),
                }
            }
            Ok(Err(e)) => panic!("terminate() failed: {e:?}"),
        }
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn bootstrap_handle_kill_forced() {
        // Root proc + client instance (so the child can dial back).
        let root =
            hyperactor::Proc::direct(ChannelTransport::Unix.any(), "root".to_string()).unwrap();
        let instance = root.client("client");

        let mgr = BootstrapProcManager::new(BootstrapCommand::test(), root.gateway()).unwrap();

        // Proc identity + host backend channel the child will dial.
        let (proc_id, backend_addr) = make_proc_id_and_backend_addr(&instance, "t_kill").await;

        // Launch the child bootstrap process.
        let handle = mgr
            .spawn(
                proc_id.clone(),
                backend_addr.clone(),
                BootstrapProcConfig {
                    create_rank: 0,
                    client_config_override: Attrs::new(),
                    proc_bind: None,
                    bootstrap_command: None,
                },
            )
            .await
            .expect("spawn bootstrap child");

        // Wait until the child reports Ready (addr+agent returned via
        // callback).
        handle.ready().await.expect("ready");

        // Force-kill the child and assert we observe a Killed
        // terminal status.
        let deadline = Duration::from_secs(5);
        match tokio::time::timeout(deadline, handle.kill()).await {
            Err(_) => panic!("kill() future hung"),
            Ok(Ok(st)) => {
                // We expect a KILLED terminal state.
                match st {
                    ProcStatus::Killed { signal, .. } => {
                        // On Linux this should be SIGKILL (9).
                        assert_eq!(signal, libc::SIGKILL, "expected SIGKILL; got {}", signal);
                    }
                    other => panic!("expected Killed status after kill(); got: {other:?}"),
                }
            }
            Ok(Err(e)) => panic!("kill() failed: {e:?}"),
        }
    }

    #[tokio::test]
    #[cfg(fbcode_build)]
    async fn test_host_bootstrap() {
        use crate::host_mesh::host_agent::GetLocalProcClient;
        use crate::proc_agent::NewClientInstanceClient;

        // Create a local instance just to call the local bootstrap actor.
        // We should find a way to avoid this for local handles.
        let temp_proc = Proc::isolated();
        let temp_instance = temp_proc.client("temp");

        let handle = host(HostSpec {
            command: Some(BootstrapCommand::test()),
            ..HostSpec::new(
                ProcAddr::new(
                    service_proc_id(),
                    ChannelAddr::any(ChannelTransport::Unix).into(),
                ),
                Gateway::global().clone(),
            )
        })
        .await
        .unwrap();

        let local_proc = handle.0.get_local_proc(&temp_instance).await.unwrap();
        let _local_instance = local_proc
            .new_client_instance(&temp_instance)
            .await
            .unwrap();
    }

    // BootstrapProcManager OnceLock Semantics Tests
    //
    // These tests verify the "install exactly once / default locks
    // in" behavior of the proc launcher OnceLock.

    use std::time::Duration;

    use crate::proc_launcher::LaunchOptions;
    use crate::proc_launcher::LaunchResult;
    use crate::proc_launcher::ProcExitKind;
    use crate::proc_launcher::ProcExitResult;
    use crate::proc_launcher::ProcLauncher;
    use crate::proc_launcher::ProcLauncherError;
    use crate::proc_launcher::StdioHandling;

    /// A dummy proc launcher for testing. Does not actually launch
    /// anything.
    #[allow(dead_code)]
    struct DummyLauncher {
        /// Marker value to identify this instance.
        marker: u64,
    }

    impl DummyLauncher {
        #[allow(dead_code)]
        fn new(marker: u64) -> Self {
            Self { marker }
        }

        #[allow(dead_code)]
        fn marker(&self) -> u64 {
            self.marker
        }
    }

    #[async_trait::async_trait]
    impl ProcLauncher for DummyLauncher {
        async fn launch(
            &self,
            _proc_id: &ProcAddr,
            _opts: LaunchOptions,
        ) -> Result<LaunchResult, ProcLauncherError> {
            let (tx, rx) = tokio::sync::oneshot::channel();
            // Immediately send exit result
            let _ = tx.send(ProcExitResult {
                observed_at: Instant::now(),
                kind: ProcExitKind::Exited { code: 0 },
                stderr_tail: Some(vec![]),
            });
            Ok(LaunchResult {
                pid: None,
                started_at: std::time::SystemTime::now(),
                stdio: StdioHandling::ManagedByLauncher,
                exit_rx: rx,
            })
        }

        async fn terminate(
            &self,
            _proc_id: &ProcAddr,
            _timeout: Duration,
        ) -> Result<(), ProcLauncherError> {
            Ok(())
        }

        async fn kill(&self, _proc_id: &ProcAddr) -> Result<(), ProcLauncherError> {
            Ok(())
        }
    }

    /// A launcher that declares hybrid-vsock reachability and launches nothing.
    struct HybridVsockDeclaringLauncher;

    #[async_trait::async_trait]
    impl ProcLauncher for HybridVsockDeclaringLauncher {
        fn reachability(&self) -> ProcReachability {
            ProcReachability::HybridVsock
        }

        async fn launch(
            &self,
            _proc_id: &ProcAddr,
            _opts: LaunchOptions,
        ) -> Result<LaunchResult, ProcLauncherError> {
            unreachable!("declaration tests do not launch")
        }

        async fn terminate(
            &self,
            _proc_id: &ProcAddr,
            _timeout: Duration,
        ) -> Result<(), ProcLauncherError> {
            unreachable!("declaration tests do not terminate")
        }

        async fn kill(&self, _proc_id: &ProcAddr) -> Result<(), ProcLauncherError> {
            unreachable!("declaration tests do not kill")
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_set_launcher_accepts_hybrid_vsock() {
        let manager =
            BootstrapProcManager::new(BootstrapCommand::default(), Gateway::new()).unwrap();
        manager
            .set_launcher(Arc::new(HybridVsockDeclaringLauncher))
            .unwrap();
        assert_eq!(
            manager.launcher().reachability(),
            ProcReachability::HybridVsock
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn test_set_launcher_rejects_hybrid_vsock_off_linux() {
        let manager =
            BootstrapProcManager::new(BootstrapCommand::default(), Gateway::new()).unwrap();
        assert!(
            manager
                .set_launcher(Arc::new(HybridVsockDeclaringLauncher))
                .is_err()
        );
        manager
            .set_launcher(Arc::new(DummyLauncher::new(1)))
            .expect("a rejected install must leave the host installable");
    }

    // set_launcher() then launcher() returns the same Arc.
    #[test]
    #[cfg(fbcode_build)]
    fn test_set_launcher_then_get() {
        let manager = BootstrapProcManager::new(BootstrapCommand::test(), Gateway::new()).unwrap();

        let custom: Arc<dyn ProcLauncher> = Arc::new(DummyLauncher::new(42));
        let custom_ptr = Arc::as_ptr(&custom);

        // Install the custom launcher
        manager.set_launcher(custom).unwrap();

        // Get the launcher and verify it's the same Arc
        let got = manager.launcher();
        let got_ptr = Arc::as_ptr(got);

        assert_eq!(
            custom_ptr, got_ptr,
            "launcher() should return the same Arc that was set"
        );
    }

    // launcher() first (forces default init), then set_launcher()
    // fails.
    #[test]
    #[cfg(fbcode_build)]
    fn test_get_launcher_then_set_fails() {
        let manager = BootstrapProcManager::new(BootstrapCommand::test(), Gateway::new()).unwrap();

        // Force default initialization by calling launcher()
        let _ = manager.launcher();

        // Now try to set a custom launcher - should fail
        let custom: Arc<dyn ProcLauncher> = Arc::new(DummyLauncher::new(99));
        let result = manager.set_launcher(custom);

        assert!(
            result.is_err(),
            "set_launcher should fail after launcher() was called"
        );

        // Verify error message mentions the cause
        let err = result.unwrap_err();
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("already initialized"),
            "error should mention 'already initialized', got: {}",
            err_msg
        );
    }

    // set_launcher() twice fails.
    #[test]
    #[cfg(fbcode_build)]
    fn test_set_launcher_twice_fails() {
        let manager = BootstrapProcManager::new(BootstrapCommand::test(), Gateway::new()).unwrap();

        let first: Arc<dyn ProcLauncher> = Arc::new(DummyLauncher::new(1));
        let second: Arc<dyn ProcLauncher> = Arc::new(DummyLauncher::new(2));

        // First set should succeed
        manager.set_launcher(first).unwrap();

        // Second set should fail
        let result = manager.set_launcher(second);
        assert!(result.is_err(), "second set_launcher should fail");

        // Verify error message
        let err = result.unwrap_err();
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("already initialized"),
            "error should mention 'already initialized', got: {}",
            err_msg
        );
    }

    /// OnceLock is empty before any call.
    #[test]
    #[cfg(fbcode_build)]
    fn test_launcher_initially_empty() {
        let manager = BootstrapProcManager::new(BootstrapCommand::test(), Gateway::new()).unwrap();

        // At this point, the OnceLock should be empty (not yet
        // initialized) We can verify this by successfully calling
        // set_launcher
        let custom: Arc<dyn ProcLauncher> = Arc::new(DummyLauncher::new(123));
        let result = manager.set_launcher(custom);

        assert!(
            result.is_ok(),
            "set_launcher should succeed on fresh manager"
        );
    }

    /// launcher() returns the same Arc on repeated calls.
    #[test]
    #[cfg(fbcode_build)]
    fn test_launcher_idempotent() {
        let manager = BootstrapProcManager::new(BootstrapCommand::test(), Gateway::new()).unwrap();

        // Call launcher() twice
        let first = manager.launcher();
        let second = manager.launcher();

        // Should return the same Arc (same pointer)
        assert!(
            Arc::ptr_eq(first, second),
            "launcher() should return the same Arc on repeated calls"
        );
    }
}
