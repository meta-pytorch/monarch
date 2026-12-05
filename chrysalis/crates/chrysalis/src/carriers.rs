/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! How a node's deployment chooses which sockets to bind.
//!
//! Relay 2 joins Relay 1 over UDP and listens for its own Firecracker guests
//! over vsock. Its `VmCarriers::Udp` configuration holds its local UDP bind,
//! its vsock listen addresses, and Relay 1's UDP address and PID.
//!
//! `parent_config` returns the address Relay 2 uses to reach Relay 1 and the
//! PID Relay 1 must authenticate as. `bind_socket` opens Relay 2's sockets and
//! puts UDP first in the [`DatagramSocketSet`](crate::DatagramSocketSet).
//! Relay 2 advertises that UDP address, so Relay 1 can send traffic to
//! Relay 2 and its guests.
//!
//! The Python bindings use `VmCarriers` to start nodes in this deployment.
//! A caller that needs to wrap the socket set, to record traffic for
//! example, can use `bind_socket` directly. See
//! `carriers::vm` for the other configurations in the VM deployment.
//!
//! `chrysalis-cli` and `chrysalis-scale` assemble their carriers directly.
//! The CLI can bind a wildcard and learn its advertised address from a
//! peer. Scale chooses between direct and routed UDP transports.

#[cfg(target_os = "linux")]
pub(crate) mod vm;
