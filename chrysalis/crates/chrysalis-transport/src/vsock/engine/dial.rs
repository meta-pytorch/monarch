/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::sync::Arc;

use bytes::Bytes;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt as _;
use tokio::net::UnixStream;
use tokio::sync::mpsc;

use super::Cancel;
use super::ConnectionResources;
use super::VsockDatagramEngine;
use crate::DatagramAddr;
use crate::vsock::address::VsockDialAddr;
use crate::vsock::hybrid::hybrid_connect;
use crate::vsock::native::native_connect;

/// Owns cleanup while one physical destination is being connected.
///
/// For example, Alice reaches her parent Relay 1 through Relay 1's `native:`
/// address, host CID 2, port 5001:
///
/// 1. Alice's engine, running in her guest, reserves Relay 1's `native:2:5001`
///    address in its local connection map.
/// 2. While the connection is being opened, Alice stores datagrams for Relay 1
///    in that connection's send queue.
/// 3. `Dial` connects to host CID 2, port 5001 and sends Alice's HELLO frame.
/// 4. After HELLO is sent, the engine splits Alice's connected
///    `NativeStreamEndpoint`—Alice's local handle for this connection—into read
///    and write halves and starts one task for each. The writer drains the
///    queued datagrams; both tasks share cancellation and map cleanup.
/// 5. If connecting or sending HELLO fails, or setup is cancelled, dropping
///    `Dial` removes the reserved map entry and drops the queued datagrams. A
///    later send may try again.
///
/// `remove_on_drop` records whether cleanup ownership has been transferred to
/// the established connection tasks.
pub(super) struct Dial {
    /// Engine whose connection map contains this dial's reserved entry.
    engine: Arc<VsockDatagramEngine>,

    /// Physical destination reserved for this attempt, such as Relay 1's
    /// `native:` address.
    destination: DatagramAddr,

    /// Unique ID used to ensure this attempt cannot remove a newer connection
    /// that replaced it under the same destination.
    id: u64,

    /// `true` while `Dial` owns failure cleanup; set to `false` after the
    /// established reader and writer tasks take over that responsibility.
    remove_on_drop: bool,
}

impl Dial {
    /// Creates cleanup for a connection-map entry already reserved by
    /// [`VsockDatagramEngine::queue_or_dial`].
    ///
    /// Cleanup starts enabled. If connecting or sending HELLO fails, dropping
    /// this value removes `destination` only when `id` still owns that entry.
    /// Successful setup disables this cleanup after the reader and writer tasks
    /// have started.
    pub(super) fn new(
        engine: Arc<VsockDatagramEngine>,
        destination: DatagramAddr,
        id: u64,
    ) -> Self {
        Self {
            engine,
            destination,
            id,
            remove_on_drop: true,
        }
    }

    /// Attempts to open the local stream endpoint described by `stream_addr`.
    ///
    /// For Alice connecting to Relay 1:
    ///
    /// - `stream_addr` is Relay 1's `vsock:native:2:5001` address;
    /// - `send_rx` is the receiving half of Alice's send queue for this
    ///   connection. It holds datagram frames whose next carrier hop is Relay 1.
    ///   `try_send_to` writes those frames through the matching `send_tx`, and
    ///   the established writer task drains `send_rx` onto Alice's stream
    ///   endpoint;
    /// - `cancel` becomes the shared cancellation signal for the established
    ///   reader and writer tasks.
    ///
    /// Datagrams whose next carrier hop is Relay 1 follow this path:
    ///
    /// ```text
    /// Alice try_send_to(Relay 1)
    /// → send_tx
    /// → per-connection send queue
    /// → send_rx
    /// → Alice writer task
    /// → Alice's native-vsock endpoint
    /// → Firecracker bridge
    /// → Relay 1's accepted UnixStream endpoint
    /// ```
    ///
    /// `Native`, `Hybrid`, and `UnixStream` each perform one connection
    /// attempt. For the Alice example, `Native` connects to host CID 2, port
    /// 5001 and returns Alice's local `NativeStreamEndpoint`.
    ///
    /// On success, the endpoint, cancellation signal, and `send_rx` are passed
    /// to [`Self::established`]. On failure, this method returns without
    /// disabling cleanup, so `Drop` removes the reserved map entry and drops
    /// `send_rx`, discarding its queued datagrams.
    ///
    /// A peer's `node:` name cannot be dialed, so the type admits only dial
    /// addresses; `queue_or_dial` answers a name with no live connection
    /// before a `Dial` is created.
    pub(super) async fn run(
        mut self,
        stream_addr: VsockDialAddr,
        cancel: Arc<Cancel>,
        send_rx: mpsc::Receiver<Bytes>,
    ) {
        match stream_addr {
            VsockDialAddr::Native { cid, port } => {
                if let Ok(endpoint) = native_connect(cid.get(), port.get()).await {
                    self.established(endpoint, cancel, send_rx).await;
                }
            }
            VsockDialAddr::Hybrid { port, uds } => {
                if let Ok(endpoint) = hybrid_connect(uds.as_path(), port.get()).await {
                    self.established(endpoint, cancel, send_rx).await;
                }
            }
            VsockDialAddr::UnixStream(path) => {
                if let Ok(endpoint) = UnixStream::connect(path.as_path()).await {
                    self.established(endpoint, cancel, send_rx).await;
                }
            }
        }
    }

    /// Completes setup after the physical stream endpoint has connected.
    ///
    /// For Alice connecting to Relay 1, `endpoint` is Alice's connected
    /// `NativeStreamEndpoint`, `send_rx` contains the datagrams waiting to cross
    /// that connection, and `cancel` will stop both established connection
    /// tasks.
    ///
    /// HELLO must be the first frame written to the endpoint. If that write
    /// fails, this method returns while `Dial` still owns cleanup. After HELLO
    /// succeeds, the endpoint halves, send queue, cancellation signal,
    /// destination, and connection ID are transferred together to
    /// [`VsockDatagramEngine::run_connection`]. Only then is `Dial` cleanup
    /// disabled.
    async fn established<Endpoint>(
        &mut self,
        endpoint: Endpoint,
        cancel: Arc<Cancel>,
        send_rx: mpsc::Receiver<Bytes>,
    ) where
        Endpoint: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        // Reader and writer tasks need independent access to the local
        // endpoint.
        let (read, mut write) = tokio::io::split(endpoint);

        // HELLO must precede every datagram on a connection opened by this
        // engine.
        if write.write_all(&self.engine.hello).await.is_err() {
            return;
        }

        // Transfer all established-connection resources as one valid bundle.
        self.engine.run_connection(ConnectionResources {
            label: self.destination.clone(),
            id: self.id,
            cancel,
            read,
            write,
            send_rx,
        });

        // The reader/writer task guards now own map cleanup.
        self.remove_on_drop = false;
    }
}

impl Drop for Dial {
    fn drop(&mut self) {
        if self.remove_on_drop {
            self.engine.remove_if_owned(&self.destination, self.id);
        }
    }
}
