/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Proc launching abstraction.
//!
//! This module defines a small strategy interface, [`ProcLauncher`],
//! used by
//! [`BootstrapProcManager`](crate::bootstrap::BootstrapProcManager)
//! to start and stop procs while keeping lifecycle tracking
//! centralized in the manager.
//!
//! A launcher is responsible for the *mechanics* of running a proc
//! (native OS process, container, VM, etc.) and for reporting
//! *terminal status* back to the manager.
//!
//! ## Key properties
//!
//! - **Readiness is callback-driven.** A proc is considered *ready*
//!   only when it signals readiness via the existing bootstrap
//!   callback (`callback_addr`) in the
//!   [`Bootstrap`](crate::bootstrap::Bootstrap) payload.
//!   Launchers do not determine readiness.
//! - **Terminal status is channel-driven.** `launch` returns a
//!   [`LaunchResult`] whose `exit_rx` resolves exactly once with a
//!   [`ProcExitResult`]. This channel is the single source of truth
//!   for how a proc ended.
//! - **Termination is initiation-only.** [`ProcLauncher::terminate`]
//!   and [`ProcLauncher::kill`] initiate shutdown and return without
//!   waiting for the proc to exit; callers observe completion by
//!   awaiting `exit_rx` (or a higher level handle built on it).
//!
//! ## Stdio handling
//!
//! [`StdioHandling`] describes whether stdout/stderr are made
//! available to the manager for forwarding and tail collection
//! (`Captured`), inherited (`Inherited`), or handled entirely by the
//! launcher (`ManagedByLauncher`).
#![allow(dead_code, unused_imports)] // Temporary

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use hyperactor::channel::ChannelAddr;
use serde::Deserialize;
use serde::Serialize;
use tokio::process::ChildStderr;
use tokio::process::ChildStdout;
use tokio::sync::oneshot;
use typeuri::Named;

use crate::bootstrap;
use crate::bootstrap::BootstrapCommand;

mod native;
pub(crate) use native::NativeProcLauncher;

#[cfg(target_os = "linux")]
mod systemd;
#[cfg(target_os = "linux")]
pub(crate) use systemd::SystemdProcLauncher;

/// Result of launching a proc.
///
/// The launcher arranges for terminal status to be delivered on
/// `exit_rx`. `exit_rx` is the single source of truth for terminal
/// status.
#[derive(Debug)]
pub struct LaunchResult {
    /// OS process ID if known (`None` for containers/VMs without
    /// visible PID).
    pub pid: Option<u32>,
    /// Captured immediately after spawn succeeds.
    pub started_at: std::time::SystemTime,
    /// How stdio is handled.
    pub stdio: StdioHandling,
    /// Fires exactly once with the proc terminal result.
    pub exit_rx: oneshot::Receiver<ProcExitResult>,
}

/// How proc stdio is handled.
pub enum StdioHandling {
    /// Pipes provided; manager can attach StreamFwder / tail
    /// collection.
    Captured {
        stdout: ChildStdout,
        stderr: ChildStderr,
    },
    /// Inherited from parent process (no capture).
    Inherited,
    /// Launcher manages logs internally (e.g. Docker log streaming).
    /// Spawner provides stderr_tail in ProcExitResult. Manager should
    /// not attach StreamFwder.
    ManagedByLauncher,
}

impl fmt::Debug for StdioHandling {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StdioHandling::Captured { .. } => f.write_str("Captured"),
            StdioHandling::Inherited => f.write_str("Inherited"),
            StdioHandling::ManagedByLauncher => f.write_str("ManagedByLauncher"),
        }
    }
}

/// How a proc terminated.
#[derive(Debug, Clone)]
pub enum ProcExitKind {
    /// Normal exit with code.
    Exited { code: i32 },
    /// Killed by signal.
    Signaled { signal: i32, core_dumped: bool },
    /// Launcher level failure (spawn/wait/plumbing failed).
    Failed { reason: String },
}

/// Terminal status of a proc.
#[derive(Debug, Clone)]
pub struct ProcExitResult {
    /// When the launcher observed the exit, on the host's monotonic clock.
    /// Record this before cleanup or result delivery: a later host stop
    /// must not turn an already observed failure into a clean stop.
    pub observed_at: Instant,
    /// How the proc terminated.
    pub kind: ProcExitKind,
    /// Tail of stderr output if available.
    pub stderr_tail: Option<Vec<String>>,
}

/// Errors produced by proc launching / termination backends.
///
/// For now, this is intentionally lightweight:
/// - `Launch` preserves an `io::Error` source chain (useful
///   immediately).
/// - `Terminate` / `Kill` carry a string for now, since we haven't
///   committed to a concrete error taxonomy (e.g. nix vs actor RPC vs
///   container APIs).
/// - `Other` is a catch-all for plumbing / unexpected failures.
///
/// As additional launchers are introduced (e.g. actor-based
/// spawning), we can refine this into more structured variants
/// without changing the trait shape.
#[derive(Debug, thiserror::Error)]
pub enum ProcLauncherError {
    /// Failure while launching a proc (e.g. command spawn failure).
    #[error("launch failed: {0}")]
    Launch(#[source] std::io::Error),
    /// Failure while initiating graceful termination.
    #[error("terminate failed: {0}")]
    Terminate(String),
    /// Failure while initiating an immediate kill.
    #[error("kill failed: {0}")]
    Kill(String),
    /// Miscellaneous launcher failure not captured by the other
    /// variants.
    ///
    /// Useful for "shouldn't happen" plumbing errors or
    /// backend-specific cases we haven't modeled yet.
    #[error("launcher error: {0}")]
    Other(String),
}

/// Per-process CPU/NUMA binding configuration.
///
/// When attached to a proc spec, the bootstrap command is wrapped with
/// `numactl` (on NUMA systems) or `taskset` (Linux fallback) before launch.
#[derive(Clone, Debug, Default, Serialize, Deserialize, Named)]
pub struct ProcBind {
    /// NUMA node for CPU binding (`numactl --cpunodebind`).
    pub cpunodebind: Option<String>,
    /// NUMA node for memory binding (`numactl --membind`).
    pub membind: Option<String>,
    /// Physical CPU list (`numactl --physcpubind`).
    pub physcpubind: Option<String>,
    /// CPU set for taskset fallback (`taskset -c`).
    pub cpus: Option<String>,
}
wirevalue::register_type!(ProcBind);

impl From<HashMap<String, String>> for ProcBind {
    fn from(map: HashMap<String, String>) -> Self {
        Self {
            cpunodebind: map.get("cpunodebind").cloned(),
            membind: map.get("membind").cloned(),
            physcpubind: map.get("physcpubind").cloned(),
            cpus: map.get("cpus").cloned(),
        }
    }
}

/// Per-launch policy computed by the manager and handed to the
/// launcher.
///
/// Motivation: different launch backends (native OS process, docker,
/// python/actor protocol) need different *mechanics*, but they should
/// all receive the same *intent* from the manager:
/// - do we need a stdio stream we can forward / tail?
/// - if so, how many tail lines should be retained for diagnostics?
/// - if forwarding over the mesh is enabled, what channel address
///   should be used (if applicable)?

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    /// Serialized Bootstrap payload for
    /// HYPERACTOR_MESH_BOOTSTRAP_MODE env var.
    pub bootstrap_payload: String,

    /// Human-readable process name for HYPERACTOR_PROCESS_NAME env
    /// var.
    pub process_name: String,

    /// The bootstrap command describing what should be executed for a
    /// proc.
    ///
    /// This is the *payload* of what to run; the launcher decides
    /// *how* to run it:
    /// - Native launcher: execs it directly (spawns the command).
    /// - systemd/container/VM/actor launchers: may treat it as the
    ///   command to run *inside* the launched environment.
    ///
    /// Used by backends to construct the actual invocation.
    pub command: BootstrapCommand,

    /// If true, the manager wants access to a stream (pipes or an
    /// equivalent).
    ///
    /// Native: pipe stdout/stderr (`Stdio::piped()`), return
    /// `StdioHandling::Captured`. Docker/Python: may implement as log
    /// streaming, RPC, etc., or ignore and return
    /// `StdioHandling::ManagedByLauncher` / `Inherited` depending on
    /// capability.
    pub want_stdio: bool,

    /// Max number of stderr (and/or stdout) lines retained for
    /// diagnostics/tailing.
    ///
    /// Manager uses this when attaching `StreamFwder` for native
    /// `Captured` pipes. Backends that manage logs internally may use
    /// it to decide how much to retain before reporting `stderr_tail`
    /// in `ProcExitResult`.
    ///
    /// `0` means "no tail buffering requested".
    pub tail_lines: usize,

    /// Optional "forward logs over mesh" address.
    ///
    /// This is **provisioned by the manager** when log-forwarding is
    /// enabled.
    /// - `None` means "no mesh log forwarding requested".
    /// - `Some(addr)` means "arrange for child logs to be forwarded
    ///   to `addr`" (if the backend supports it).
    ///
    /// Native backend: sets `BOOTSTRAP_LOG_CHANNEL=addr` in the child
    /// env when `Some`. Other backends may ignore it or use it to
    /// wire their own forwarding mechanism.
    pub log_channel: Option<ChannelAddr>,

    /// Optional CPU/NUMA binding for this proc.
    ///
    /// Launchers that support binding should apply it using
    /// backend-appropriate mechanisms (e.g., `numactl` for native,
    /// unit properties for systemd). Launchers that do not support
    /// it may ignore this field.
    pub proc_bind: Option<ProcBind>,

    /// The VM manager's Unix socket path, supplied by the bootstrap manager.
    /// For [`ProcReachability::HybridVsock`], the launcher configures the
    /// VM manager to use this path (Firecracker's `uds_path`).
    /// `None` for Unix launches.
    ///
    /// Monarch listens on `<path>_10000` for messages from the proc and
    /// `<path>_10001` for its readiness report. The proc listens on guest
    /// vsock port `10002`. These three ports are reserved for Monarch.
    pub vsock_uds_path: Option<PathBuf>,
}

/// Format a human-readable process name for diagnostics and logs.
///
/// Used by launchers to set `HYPERACTOR_PROCESS_NAME` environment
/// variable.
///
/// This string is intended for operators (not for stable identity).
/// We populate `PROCESS_NAME_ENV` with it so the launched proc can
/// include a friendly identifier in logs, crash reports, etc.
///
/// Format:
/// - `ProcAddr(_, name)` → `<name> @ <host_process_name>`
///
/// The host identity is taken from the current process's
/// `HYPERACTOR_PROCESS_NAME`, falling back to the machine hostname.
/// This groups procs under their host process in traces and logs.
pub fn format_process_name(proc_id: &hyperactor::ProcAddr) -> String {
    let who = proc_id
        .label()
        .map(|l| l.as_str().to_string())
        .unwrap_or_else(|| proc_id.id().to_string());

    let host = std::env::var(bootstrap::PROCESS_NAME_ENV).unwrap_or_else(|_| {
        hostname::get()
            .unwrap_or_else(|_| "unknown_host".into())
            .into_string()
            .unwrap_or("unknown_host".to_string())
    });

    format!("{} @ {}", who, host)
}

/// The connection scheme used between the host and a launcher's procs.
/// The bootstrap manager uses it to prepare listeners and addresses
/// before launch.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Serialize,
    Deserialize,
    strum::EnumString,
    strum::Display
)]
#[strum(serialize_all = "snake_case")]
pub enum ProcReachability {
    /// The host and proc connect directly to each other's Unix sockets.
    #[default]
    Unix,
    /// The proc uses vsock inside a VM. The VM manager, such as
    /// Firecracker, bridges connections between guest vsock and host
    /// Unix sockets:
    /// - The proc reaches the host's Unix listeners through vsock.
    /// - The host reaches the proc's vsock listener through the VM
    ///   manager's Unix socket.
    ///
    /// Linux only.
    HybridVsock,
}

/// Interface for starting and stopping procs and declaring their
/// connection scheme.
///
/// Before launch, `BootstrapProcManager` uses [`Self::reachability`]
/// to prepare communication between the host and proc. The launcher
/// starts the proc using the supplied [`LaunchOptions`]; the manager
/// tracks readiness and exit.
///
/// Contract:
/// - **Readiness is determined by the bootstrap callback mechanism
///   (`callback_addr`)**, not by this trait. A proc is considered
///   ready only when it invokes the callback, regardless of its
///   underlying execution state.
/// - **Terminal status is sourced from `LaunchResult::exit_rx`**:
///   `launch` must return an `exit_rx` that resolves exactly once
///   with the proc's terminal outcome. Implementations must ensure
///   `exit_rx` resolves even if setup fails after partial work (for
///   example, if spawning succeeds but exit monitoring cannot be
///   established).
/// - `terminate` and `kill` initiate shutdown and return without
///   waiting for exit. Callers observe completion by awaiting
///   `exit_rx` (or a higher-level handle built on it).
///
/// **Process tree semantics:** A launched proc may involve wrapper
/// processes (shell, runtime shims, sanitizers) and/or spawn
/// descendants. Launchers should treat termination as applying to the
/// entire launched process tree (e.g., by placing the child in its
/// own process group and signaling the group). Callers must not
/// assume the returned PID is the only process that needs
/// terminating.
#[async_trait]
pub trait ProcLauncher: Send + Sync + 'static {
    /// Declares which connection scheme the bootstrap manager prepares.
    /// Defaults to Unix; launchers using hybrid vsock override this method.
    fn reachability(&self) -> ProcReachability {
        ProcReachability::Unix
    }

    /// Launch a proc using the provided bootstrap payload and config.
    ///
    /// Implementations must:
    /// - Start the underlying proc/container/VM.
    /// - Arrange for `LaunchResult::exit_rx` to resolve exactly once
    ///   with the terminal outcome.
    /// - Return quickly after starting the proc (readiness is handled
    ///   elsewhere).
    ///
    /// `opts` communicates *policy/intent* computed by the manager.
    /// The launcher uses it to choose backend-specific mechanics
    /// (pipes vs inherit, log streaming, etc.).
    async fn launch(
        &self,
        proc_id: &hyperactor::ProcAddr,
        opts: LaunchOptions,
    ) -> Result<LaunchResult, ProcLauncherError>;

    /// Initiate graceful termination.
    ///
    /// Semantics:
    /// - Send a graceful termination request (SIGTERM / RPC / API
    ///   call).
    /// - Schedule escalation to `kill` after `timeout` if
    ///   appropriate.
    /// - Return immediately; final status is delivered through
    ///   `exit_rx`.
    ///
    /// This is a fallback mechanism used when higher-level
    /// (agent-first) termination cannot be applied or fails.
    async fn terminate(
        &self,
        proc_id: &hyperactor::ProcAddr,
        timeout: Duration,
    ) -> Result<(), ProcLauncherError>;

    /// Initiate a force-kill.
    ///
    /// Semantics:
    /// - Request termination as forcefully as the backend allows.
    /// - Return immediately; final status is delivered through
    ///   `exit_rx`.
    ///
    /// The exact mechanism is backend-specific:
    /// - **Native**: sends SIGKILL directly to the PID.
    /// - **Systemd**: calls `StopUnit` (same as `terminate`), which
    ///   sends SIGTERM and escalates to SIGKILL after the unit's
    ///   configured timeout. There is no separate "immediate SIGKILL"
    ///   API in the systemd D-Bus interface without adding `KillUnit`.
    ///
    /// **Note**: For backends like systemd, `kill()` currently behaves
    /// identically to `terminate()`. Callers who need a stronger
    /// guarantee should await `exit_rx` with a timeout rather than
    /// assuming immediate termination.
    ///
    /// Idempotent behavior is preferred: killing an already-dead proc
    /// should not be treated as an error unless the backend cannot
    /// determine state.
    async fn kill(&self, proc_id: &hyperactor::ProcAddr) -> Result<(), ProcLauncherError>;
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn test_proc_reachability_text() {
        for (text, reachability) in [
            ("unix", ProcReachability::Unix),
            ("hybrid_vsock", ProcReachability::HybridVsock),
        ] {
            assert_eq!(ProcReachability::from_str(text).unwrap(), reachability);
            assert_eq!(reachability.to_string(), text);
        }
        assert!(ProcReachability::from_str("bogus").is_err());
    }

    #[test]
    fn test_native_launcher_reachability_is_unix() {
        assert_eq!(
            NativeProcLauncher::new().reachability(),
            ProcReachability::Unix
        );
    }
}
