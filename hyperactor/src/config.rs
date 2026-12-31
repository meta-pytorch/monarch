/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Configuration keys and I/O for hyperactor.
//!
//! This module declares hyperactor-specific config keys.

use std::io::Cursor;
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

use hyperactor_config::AttrValue;
use hyperactor_config::CONFIG;
use hyperactor_config::ConfigAttr;
use hyperactor_config::NonZeroUsize;
use hyperactor_config::attrs::declare_attrs;
use serde::Deserialize;
use serde::Serialize;
use typeuri::Named;

/// Stores a PEM-encoded value, either specified directly or read from a file.
#[derive(Clone, Debug, Serialize, Named)]
#[named("hyperactor::config::Pem")]
pub enum Pem {
    /// Raw PEM value stored directly.
    Value(Vec<u8>),
    /// Path to a file containing the PEM data.
    File(PathBuf),
    /// Static path string (for use in const/static contexts).
    StaticPath(&'static str),
}

// Custom Deserialize implementation because StaticPath contains &'static str
impl<'de> Deserialize<'de> for Pem {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        enum PemDeserialize {
            Value(Vec<u8>),
            File(PathBuf),
            // StaticPath deserializes as a File since we can't deserialize &'static str
            StaticPath(String),
        }

        match PemDeserialize::deserialize(deserializer)? {
            PemDeserialize::Value(v) => Ok(Pem::Value(v)),
            PemDeserialize::File(p) => Ok(Pem::File(p)),
            // Convert StaticPath string to File during deserialization
            PemDeserialize::StaticPath(s) => Ok(Pem::File(PathBuf::from(s))),
        }
    }
}

impl AttrValue for Pem {
    fn display(&self) -> String {
        match self {
            Pem::Value(data) => String::from_utf8_lossy(data).to_string(),
            Pem::File(path) => path.display().to_string(),
            Pem::StaticPath(path) => path.to_string(),
        }
    }

    fn parse(value: &str) -> Result<Self, anyhow::Error> {
        // PEM data starts with "-----BEGIN"
        if value.trim_start().starts_with("-----BEGIN") {
            Ok(Pem::Value(value.as_bytes().to_vec()))
        } else {
            Ok(Pem::File(PathBuf::from(value)))
        }
    }
}

impl Pem {
    /// Returns a reader for the PEM data.
    pub fn reader(&self) -> std::io::Result<Box<dyn Read + '_>> {
        match self {
            Pem::Value(data) => Ok(Box::new(Cursor::new(data))),
            Pem::File(path) => Ok(Box::new(std::fs::File::open(path)?)),
            Pem::StaticPath(path) => Ok(Box::new(std::fs::File::open(path)?)),
        }
    }
}

/// A bundle of PEM files for TLS configuration: CA certificate, server/client certificate, and private key.
#[derive(Clone, Debug)]
pub struct PemBundle {
    /// The CA certificate used to verify peer certificates.
    pub ca: Pem,
    /// The certificate to present to peers.
    pub cert: Pem,
    /// The private key for the certificate.
    pub key: Pem,
}

// Declare hyperactor-specific configuration keys
declare_attrs! {
    /// Maximum frame length for codec
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CODEC_MAX_FRAME_LENGTH".to_string()),
        Some("codec_max_frame_length".to_string()),
    ))
    pub attr CODEC_MAX_FRAME_LENGTH: usize = 10 * 1024 * 1024 * 1024; // 10 GiB

    /// Message delivery timeout
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT".to_string()),
        Some("message_delivery_timeout".to_string()),
    ))
    pub attr MESSAGE_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

    /// Maximum wait for an actor monitor's status or delivery-progress reply.
    /// Read when the monitor is spawned. A timeout fails the observer; it does
    /// not stop the monitored actor unless the monitor is used as a supervisor.
    /// For actor meshes, keep this below `DATA_SUPERVISION_TIMEOUT`, allowing
    /// for the monitor's initial delay (2s), worker keepalive interval (5s),
    /// and message delivery before the owner permanently fails the worker.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_ACTOR_MONITOR_REQUEST_TIMEOUT".to_string()),
        Some("actor_monitor_request_timeout".to_string()),
    ))
    pub attr ACTOR_MONITOR_REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

    /// Interval between an actor monitor's status polls. Read when the
    /// monitor is spawned. Larger values poll less frequently, reducing
    /// load and spurious timeouts on hosts that freeze briefly, at the
    /// cost of slower failure detection.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_ACTOR_MONITOR_POLL_INTERVAL".to_string()),
        Some("actor_monitor_poll_interval".to_string()),
    ))
    pub attr ACTOR_MONITOR_POLL_INTERVAL: Duration = Duration::from_secs(1);

    /// How long an actor monitor waits for delivery progress before
    /// reporting `DeliveryProgressStalled`. Read when the monitor is
    /// spawned via `MonitorableEndpoint::monitor`. Larger values tolerate
    /// longer host freezes before declaring the actor stalled.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_ACTOR_MONITOR_DELIVERY_TIMEOUT".to_string()),
        Some("actor_monitor_delivery_timeout".to_string()),
    ))
    pub attr ACTOR_MONITOR_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

    /// How long a proc buffers messages for an actor that has not yet
    /// bound its mailbox before returning them as undeliverable. Zero
    /// returns them immediately.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_PENDING_ACTOR_DELIVERY_TIMEOUT".to_string()),
        Some("pending_actor_delivery_timeout".to_string()),
    ))
    pub attr PENDING_ACTOR_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

    /// Maximum number of terminated actor snapshots retained per
    /// proc for post-mortem introspection. When the limit is
    /// exceeded, cleanly stopped actors are evicted first, then the
    /// most recent failures, keeping the earliest failures.
    ///
    /// This is separate from, and much lower than,
    /// [`ACTOR_TOMBSTONE_RETENTION`]. A snapshot holds a full
    /// introspection payload, while a tombstone holds only a terminal
    /// status. Evicting a snapshot only hides the actor from
    /// introspection, whereas evicting a tombstone changes how messages
    /// to the actor are delivered.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TERMINATED_SNAPSHOT_RETENTION".to_string()),
        Some("terminated_snapshot_retention".to_string()),
    ))
    pub attr TERMINATED_SNAPSHOT_RETENTION: usize = 100;

    /// Maximum number of dropped actors whose terminal status a proc
    /// retains. When the limit is exceeded, the oldest are forgotten: a
    /// status query or message for a forgotten actor is handled as for an
    /// actor that does not exist, after
    /// [`PENDING_ACTOR_DELIVERY_TIMEOUT`].
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_ACTOR_TOMBSTONE_RETENTION".to_string()),
        Some("actor_tombstone_retention".to_string()),
    ))
    pub attr ACTOR_TOMBSTONE_RETENTION: usize = 10_000;

    /// Timeout to stop a proc.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_PROCESS_EXIT_TIMEOUT".to_string()),
        Some("process_exit_timeout".to_string()),
    ))
    pub attr PROCESS_EXIT_TIMEOUT: Duration = Duration::from_secs(10);

    /// Message acknowledgment interval
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESSAGE_ACK_TIME_INTERVAL".to_string()),
        Some("message_ack_time_interval".to_string()),
    ))
    pub attr MESSAGE_ACK_TIME_INTERVAL: Duration = Duration::from_millis(500);

    /// Number of messages after which to send an acknowledgment
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESSAGE_ACK_EVERY_N_MESSAGES".to_string()),
        Some("message_ack_every_n_messages".to_string()),
    ))
    pub attr MESSAGE_ACK_EVERY_N_MESSAGES: u64 = 1000;

    /// Default hop Time-To-Live for message envelopes.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESSAGE_TTL_DEFAULT".to_string()),
        Some("message_ttl_default".to_string()),
    ))
    pub attr MESSAGE_TTL_DEFAULT : u8 = 64;

    /// Maximum buffer size for split port messages
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_SPLIT_MAX_BUFFER_SIZE".to_string()),
        Some("split_max_buffer_size".to_string()),
    ))
    pub attr SPLIT_MAX_BUFFER_SIZE: usize = 5;

    /// The maximum time an update can be buffered before being reduced.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_SPLIT_MAX_BUFFER_AGE".to_string()),
        Some("split_max_buffer_age".to_string()),
    ))
    pub attr SPLIT_MAX_BUFFER_AGE: Duration = Duration::from_millis(50);

    /// Timeout used by proc mesh for stopping an actor.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_STOP_ACTOR_TIMEOUT".to_string()),
        Some("stop_actor_timeout".to_string()),
    ))
    pub attr STOP_ACTOR_TIMEOUT: Duration = Duration::from_secs(10);

    /// Timeout used by proc for running the cleanup callback on an actor.
    /// Should be less than the timeout for STOP_ACTOR_TIMEOUT.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CLEANUP_TIMEOUT".to_string()),
        Some("cleanup_timeout".to_string()),
    ))
    pub attr CLEANUP_TIMEOUT: Duration = Duration::from_secs(3);

    /// How often to check for full MPSC channel on NetRx.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CHANNEL_NET_RX_BUFFER_FULL_CHECK_INTERVAL".to_string()),
        Some("channel_net_rx_buffer_full_check_interval".to_string()),
    ))
    pub attr CHANNEL_NET_RX_BUFFER_FULL_CHECK_INTERVAL: Duration = Duration::from_secs(5);

    /// Kernel TCP keepalive idle period: the gap from last activity
    /// until the kernel sends its first probe on connections created
    /// by hyperactor's channel layer. On a healthy idle connection
    /// this is also the probe cadence (each ACK resets the timer).
    /// Total peer-death detection time is `idle + probe_budget` where
    /// `probe_budget = TCP_KEEPALIVE_INTERVAL * TCP_KEEPALIVE_RETRIES`
    /// (private constants in `channel::net`, currently 15s). Larger
    /// values reduce keepalive ACK traffic at the cost of slower
    /// peer-death detection.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CHANNEL_TCP_KEEPALIVE_IDLE".to_string()),
        Some("channel_tcp_keepalive_idle".to_string()),
    ))
    pub attr CHANNEL_TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(60);

    /// TCP congestion-control algorithm applied to channel sockets after
    /// connect/accept (e.g. `bbr`). Empty (the default) leaves the host
    /// default (`cubic`) in place, so this is a no-op for the overwhelming
    /// majority of channels; only bandwidth-bound long-haul paths (e.g.
    /// remotemount's client->leader block ship) opt in. `cubic` underfills a
    /// link with a high bandwidth-delay product; `bbr` recovers that
    /// bandwidth. Set via env `HYPERACTOR_CHANNEL_TCP_CONGESTION` or
    /// `configure(channel_tcp_congestion="bbr")`.
    ///
    /// PROCESS-LOCAL, deliberately: the right controller is a property of the
    /// LINK, not of the mesh, and the procs in one mesh do not share a link
    /// profile. A client shipping across a DC has a high bandwidth-delay
    /// product and wants `bbr`; the intra-cluster hops between workers do not,
    /// and `bbr` measurably hurts them. Propagating one value to every proc
    /// forces a single answer on links that want different ones -- measured on
    /// MAST at 256 hosts, cold `import torch`:
    ///
    /// ```text
    ///     bbr on client + relays    39.0s
    ///     cubic everywhere          31.2s
    ///     bbr on client only        19.0s
    /// ```
    ///
    /// A proc that genuinely wants a non-default controller sets the env var,
    /// which is per-proc and still resolves above everything else.

    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CHANNEL_TCP_CONGESTION".to_string()),
        Some("channel_tcp_congestion".to_string()),
    ).process_local())
    pub attr CHANNEL_TCP_CONGESTION: String = String::new();

    /// Maximum time `Link::next()` spends retrying a failed connect
    /// before giving up. Pairs with TCP keepalive: keepalive surfaces
    /// peer death as an I/O error, then the connect-retry loop quits
    /// after this bound and the outer NetTx loop terminates the link
    /// with `TxStatus::Closed`.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_CHANNEL_RECONNECT_TIMEOUT".to_string()),
        Some("channel_reconnect_timeout".to_string()),
    ))
    pub attr CHANNEL_RECONNECT_TIMEOUT: Duration = Duration::from_secs(60);

    /// Sampling rate for logging message latency
    /// Set to 0.01 for 1% sampling, 0.1 for 10% sampling, 0.90 for 90% sampling, etc.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_MESSAGE_LATENCY_SAMPLING_RATE".to_string()),
        Some("message_latency_sampling_rate".to_string()),
    ))
    pub attr MESSAGE_LATENCY_SAMPLING_RATE: f32 = 0.01;

    /// Whether to enable dest actor reordering buffer.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_ENABLE_DEST_ACTOR_REORDERING_BUFFER".to_string()),
        Some("enable_dest_actor_reordering_buffer".to_string()),
    ))
    pub attr ENABLE_DEST_ACTOR_REORDERING_BUFFER: bool = true;

    /// Maximum number of destination keys assigned while holding the
    /// sequencer lock.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_SEQUENCER_MAX_LOCKED_KEYS".to_string()),
        Some("sequencer_max_locked_keys".to_string()),
    ))
    pub attr SEQUENCER_MAX_LOCKED_KEYS: NonZeroUsize =
        NonZeroUsize::new(128).expect("128 is non-zero");

    /// Timeout for [`Host::spawn`] to await proc readiness.
    ///
    /// Default: 30 seconds. If set to zero, disables the timeout and
    /// waits indefinitely.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_HOST_SPAWN_READY_TIMEOUT".to_string()),
        Some("host_spawn_ready_timeout".to_string()),
    ))
    pub attr HOST_SPAWN_READY_TIMEOUT: Duration = Duration::from_secs(30);

    /// Heartbeat interval for server health metrics. The server emits a
    /// heartbeat metric at this interval to indicate it is alive.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_SERVER_HEARTBEAT_INTERVAL".to_string()),
        Some("server_heartbeat_interval".to_string()),
    ))
    pub attr SERVER_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);

    /// Timeout for best-effort forwarder flush during proc/actor
    /// teardown. If the remote side has already torn down its
    /// networking, acks may never arrive; this timeout prevents the
    /// flush from hanging indefinitely.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_FORWARDER_FLUSH_TIMEOUT".to_string()),
        Some("forwarder_flush_timeout".to_string()),
    ))
    pub attr FORWARDER_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

    /// Path to TLS certificate file for the 'tls' transport.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_CERT".to_string()),
        Some("hyperactor_tls_cert".to_string()),
    ).process_local())
    pub attr TLS_CERT: Pem = Pem::StaticPath("/etc/hyperactor/tls/tls.crt");

    /// Path to TLS private key file for the 'tls' transport.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_KEY".to_string()),
        Some("hyperactor_tls_key".to_string()),
    ).process_local())
    pub attr TLS_KEY: Pem = Pem::StaticPath("/etc/hyperactor/tls/tls.key");

    /// Path to TLS CA certificate file for the 'tls' transport.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_CA".to_string()),
        Some("hyperactor_tls_ca".to_string()),
    ).process_local())
    pub attr TLS_CA: Pem = Pem::StaticPath("/etc/hyperactor/tls/ca.crt");

    /// Refuse every incoming `tls://` and `metatls://` connection when no
    /// peer policy is registered (see [`crate::channel::admission`]). A
    /// launcher sets it in each protected process's environment.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_PEER_POLICY_REQUIRED".to_string()),
        Some("tls_peer_policy_required".to_string()),
    ).process_local())
    pub attr TLS_PEER_POLICY_REQUIRED: bool = false;

    /// How long an incoming TLS connection waits for the peer policy's
    /// verdict before it is refused.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_PEER_POLICY_TIMEOUT".to_string()),
        Some("tls_peer_policy_timeout".to_string()),
    ).process_local())
    pub attr TLS_PEER_POLICY_TIMEOUT: Duration = Duration::from_secs(30);

    /// The most peer policy calls in flight at once. An incoming TLS
    /// connection that would exceed it is refused at once. It is read once,
    /// when the peer policy is registered.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_TLS_PEER_POLICY_MAX_PENDING".to_string()),
        Some("tls_peer_policy_max_pending".to_string()),
    ).process_local())
    pub attr TLS_PEER_POLICY_MAX_PENDING: NonZeroUsize =
        NonZeroUsize::new(64).expect("64 is non-zero");

    /// Make MetaTLS links present this task's certificate,
    /// `/var/facebook/x509_identities/server.pem`, instead of the one
    /// `THRIFT_TLS_CL_CERT_PATH` names. Other MetaTLS clients, and MetaQUIC,
    /// are unaffected.
    @meta(CONFIG = ConfigAttr::new(
        Some("HYPERACTOR_META_TLS_PRESENT_TASK_CERT".to_string()),
        Some("meta_tls_present_task_cert".to_string()),
    ).process_local())
    pub attr META_TLS_PRESENT_TASK_CERT: bool = false;
}

#[cfg(test)]
mod tests {
    #[test]
    fn channel_tcp_congestion_is_process_local() {
        let meta = CHANNEL_TCP_CONGESTION
            .attrs()
            .get(CONFIG)
            .expect("CHANNEL_TCP_CONGESTION should carry CONFIG meta");
        assert!(
            !meta.propagate,
            "CHANNEL_TCP_CONGESTION must not propagate to child procs; \
             see the attr docs for the measurement"
        );
    }

    use std::collections::HashSet;

    use hyperactor_config::Attrs;
    use hyperactor_config::from_env;
    use indoc::indoc;

    use super::*;

    /// Like the `logs_assert` injected by `#[traced_test]`, but without scope
    /// filtering. Use when asserting on events emitted outside the test's span
    /// (e.g. from spawned tasks or panic hooks).
    fn logs_assert_unscoped(f: impl Fn(&[&str]) -> Result<(), String>) {
        let buf = tracing_test::internal::global_buf().lock().unwrap();
        let logs_str = std::str::from_utf8(&buf).expect("Logs contain invalid UTF8");
        let lines: Vec<&str> = logs_str.lines().collect();
        match f(&lines) {
            Ok(()) => {}
            Err(msg) => panic!("{}", msg),
        }
    }

    const CODEC_MAX_FRAME_LENGTH_DEFAULT: usize = 10 * 1024 * 1024 * 1024;

    #[test]
    fn test_default_config() {
        let config = Attrs::new();
        assert_eq!(
            config[CODEC_MAX_FRAME_LENGTH],
            CODEC_MAX_FRAME_LENGTH_DEFAULT
        );
        assert_eq!(config[MESSAGE_DELIVERY_TIMEOUT], Duration::from_secs(30));
        assert_eq!(
            config[MESSAGE_ACK_TIME_INTERVAL],
            Duration::from_millis(500)
        );
        assert_eq!(config[MESSAGE_ACK_EVERY_N_MESSAGES], 1000);
        assert_eq!(config[SPLIT_MAX_BUFFER_SIZE], 5);
        assert_eq!(config[SEQUENCER_MAX_LOCKED_KEYS].get(), 128);
    }

    #[tracing_test::traced_test]
    #[test]
    // TODO: OSS: The logs_assert function returned an error: missing log lines: {"# export HYPERACTOR_DEFAULT_ENCODING=serde_multipart", ...}
    #[cfg_attr(not(fbcode_build), ignore)]
    fn test_from_env() {
        // Set environment variables
        // SAFETY: TODO: Audit that the environment access only happens in single-threaded code.
        unsafe { std::env::set_var("HYPERACTOR_CODEC_MAX_FRAME_LENGTH", "1024") };
        // SAFETY: TODO: Audit that the environment access only happens in single-threaded code.
        unsafe { std::env::set_var("HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT", "60s") };

        let config = from_env();

        assert_eq!(config[CODEC_MAX_FRAME_LENGTH], 1024);
        assert_eq!(config[MESSAGE_DELIVERY_TIMEOUT], Duration::from_mins(1));
        assert_eq!(
            config[MESSAGE_ACK_TIME_INTERVAL],
            Duration::from_millis(500)
        ); // Default value

        let expected_lines: HashSet<&str> = indoc! {"
            # export HYPERACTOR_MESSAGE_LATENCY_SAMPLING_RATE=0.01
            # export HYPERACTOR_CHANNEL_NET_RX_BUFFER_FULL_CHECK_INTERVAL=5s
            # export HYPERACTOR_STOP_ACTOR_TIMEOUT=10s
            # export HYPERACTOR_SPLIT_MAX_BUFFER_SIZE=5
            # export HYPERACTOR_MESSAGE_TTL_DEFAULT=64
            # export HYPERACTOR_MESSAGE_ACK_EVERY_N_MESSAGES=1000
            # export HYPERACTOR_MESSAGE_ACK_TIME_INTERVAL=500ms
            # export HYPERACTOR_PROCESS_EXIT_TIMEOUT=10s
            # export HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT=30s
            export HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT=1m
            # export HYPERACTOR_CODEC_MAX_FRAME_LENGTH=10737418240
            export HYPERACTOR_CODEC_MAX_FRAME_LENGTH=1024
            # export HYPERACTOR_CLEANUP_TIMEOUT=3s
            # export HYPERACTOR_SPLIT_MAX_BUFFER_AGE=50ms
            # export HYPERACTOR_DEFAULT_ENCODING=serde_multipart
            # export HYPERACTOR_HOST_SPAWN_READY_TIMEOUT=30s
        "}
        .trim_end()
        .lines()
        .collect();

        // For some reason, logs_contaqin fails to find these lines individually
        // (possibly to do with the fact that we have newlines in our log entries);
        // instead, we test it manually.
        logs_assert_unscoped(|logged_lines: &[&str]| {
            let mut expected_lines = expected_lines.clone(); // this is an `Fn` closure
            for logged in logged_lines {
                expected_lines.remove(logged);
            }

            if expected_lines.is_empty() {
                Ok(())
            } else {
                Err(format!("missing log lines: {:?}", expected_lines))
            }
        });

        // Clean up
        // SAFETY: TODO: Audit that the environment access only happens in single-threaded code.
        unsafe { std::env::remove_var("HYPERACTOR_CODEC_MAX_FRAME_LENGTH") };
        // SAFETY: TODO: Audit that the environment access only happens in single-threaded code.
        unsafe { std::env::remove_var("HYPERACTOR_MESSAGE_DELIVERY_TIMEOUT_SECS") };
    }

    #[test]
    fn test_defaults() {
        // Test that empty config now returns defaults via get_or_default
        let config = Attrs::new();

        // Verify that the config is empty (no values explicitly set)
        assert!(config.is_empty());

        // But getters should still return the defaults from the keys
        assert_eq!(
            config[CODEC_MAX_FRAME_LENGTH],
            CODEC_MAX_FRAME_LENGTH_DEFAULT
        );
        assert_eq!(config[MESSAGE_DELIVERY_TIMEOUT], Duration::from_secs(30));
        assert_eq!(
            config[MESSAGE_ACK_TIME_INTERVAL],
            Duration::from_millis(500)
        );
        assert_eq!(config[MESSAGE_ACK_EVERY_N_MESSAGES], 1000);
        assert_eq!(config[SPLIT_MAX_BUFFER_SIZE], 5);
        assert_eq!(config[SEQUENCER_MAX_LOCKED_KEYS].get(), 128);

        // Verify the keys have defaults
        assert!(CODEC_MAX_FRAME_LENGTH.has_default());
        assert!(MESSAGE_DELIVERY_TIMEOUT.has_default());
        assert!(MESSAGE_ACK_TIME_INTERVAL.has_default());
        assert!(MESSAGE_ACK_EVERY_N_MESSAGES.has_default());
        assert!(SPLIT_MAX_BUFFER_SIZE.has_default());
        assert!(SEQUENCER_MAX_LOCKED_KEYS.has_default());

        // Verify we can get defaults directly from keys
        assert_eq!(
            CODEC_MAX_FRAME_LENGTH.default(),
            Some(&(CODEC_MAX_FRAME_LENGTH_DEFAULT))
        );
        assert_eq!(
            MESSAGE_DELIVERY_TIMEOUT.default(),
            Some(&Duration::from_secs(30))
        );
        assert_eq!(
            MESSAGE_ACK_TIME_INTERVAL.default(),
            Some(&Duration::from_millis(500))
        );
        assert_eq!(MESSAGE_ACK_EVERY_N_MESSAGES.default(), Some(&1000));
        assert_eq!(SPLIT_MAX_BUFFER_SIZE.default(), Some(&5));
        assert_eq!(
            SEQUENCER_MAX_LOCKED_KEYS.default().map(|v| v.get()),
            Some(128)
        );
    }

    #[test]
    fn test_serialization_only_includes_set_values() {
        let mut config = Attrs::new();

        // Initially empty, serialization should be empty
        let serialized = serde_json::to_string(&config).unwrap();
        assert_eq!(serialized, "{}");

        config[CODEC_MAX_FRAME_LENGTH] = 1024;

        let serialized = serde_json::to_string(&config).unwrap();
        assert!(serialized.contains("codec_max_frame_length"));
        assert!(!serialized.contains("message_delivery_timeout")); // Default not serialized

        // Deserialize back
        let restored_config: Attrs = serde_json::from_str(&serialized).unwrap();

        // Custom value should be preserved
        assert_eq!(restored_config[CODEC_MAX_FRAME_LENGTH], 1024);

        // Defaults should still work for other values
        assert_eq!(
            restored_config[MESSAGE_DELIVERY_TIMEOUT],
            Duration::from_secs(30)
        );
    }
}
