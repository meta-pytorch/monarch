/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::io;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::net::UdpSocket as StdUdpSocket;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use anyhow::Result;
use chrysalis::DatagramSocketSet;
use chrysalis::Pid;
use chrysalis::UdpDatagramAddr;
use chrysalis::UdpSocket;
use chrysalis::UnixDatagramSocket;
use tempfile::TempDir;
use tracing::warn;

use crate::address::CarrierAddr;
use crate::address::CarrierSpec;
use crate::address::format_pid;

/// One multi-carrier binding for a CLI node.
pub(crate) struct BoundSockets {
    pub(crate) socket: Arc<DatagramSocketSet>,
    pub(crate) address: CarrierAddr,
    unix_paths: Vec<PathBuf>,
    _temp_dirs: Vec<TempDir>,
}

impl BoundSockets {
    /// Binds the requested public carrier plus a hidden carrier of the other kind.
    pub async fn bind(
        spec: &CarrierSpec,
        pid: Pid,
        advertise_to: Option<&CarrierAddr>,
    ) -> Result<Self> {
        match spec {
            CarrierSpec::Udp(authority) => Self::bind_udp(authority, pid, advertise_to).await,
            CarrierSpec::UnixAuto => {
                let directory = temporary_directory()?;
                let path = generated_path(&directory, pid, "carrier");
                Self::bind_unix(&path, true, vec![directory]).await
            }
            CarrierSpec::Unix(path) => Self::bind_unix(path, false, Vec::new()).await,
        }
    }

    async fn bind_udp(
        authority: &str,
        pid: Pid,
        advertise_to: Option<&CarrierAddr>,
    ) -> Result<Self> {
        let helper_directory = temporary_directory()?;
        Self::bind_udp_with_helper(authority, pid, advertise_to, helper_directory).await
    }

    async fn bind_udp_with_helper(
        authority: &str,
        pid: Pid,
        advertise_to: Option<&CarrierAddr>,
        helper_directory: TempDir,
    ) -> Result<Self> {
        let requested = resolve_udp(authority).await?;
        let primary = Arc::new(UdpSocket::bind(requested).await?);
        let helper_path = generated_path(&helper_directory, pid, "unix-helper");
        let helper = Arc::new(UnixDatagramSocket::bind(&helper_path)?);
        let helper_cleanup = UnixPathCleanup::new(helper_path);
        let address = CarrierAddr::Udp(advertised_udp_address(primary.address(), advertise_to)?);
        let socket = Arc::new(DatagramSocketSet::new(primary, vec![helper])?);
        Ok(Self {
            socket,
            address,
            unix_paths: vec![helper_cleanup.disarm()],
            _temp_dirs: vec![helper_directory],
        })
    }

    async fn bind_unix(path: &Path, remove_on_drop: bool, temp_dirs: Vec<TempDir>) -> Result<Self> {
        let primary = Arc::new(UnixDatagramSocket::bind(path)?);
        let primary_cleanup = UnixPathCleanup::new(path.to_owned());
        let helper =
            Arc::new(UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).await?);
        let address = CarrierAddr::Unix(path.to_owned());
        let socket = Arc::new(DatagramSocketSet::new(primary, vec![helper])?);
        let primary_path = primary_cleanup.disarm();
        Ok(Self {
            socket,
            address,
            unix_paths: remove_on_drop.then_some(primary_path).into_iter().collect(),
            _temp_dirs: temp_dirs,
        })
    }
}

fn advertised_udp_address(
    bound: SocketAddr,
    advertise_to: Option<&CarrierAddr>,
) -> io::Result<UdpDatagramAddr> {
    if !bound.ip().is_unspecified() {
        // A bound IPv4-mapped wildcard is not unspecified as an IPv6 address,
        // but it is no endpoint either, so it is rejected here.
        return UdpDatagramAddr::try_from(bound).map_err(invalid_input);
    }
    let Some(CarrierAddr::Udp(peer)) = advertise_to else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "wildcard UDP carrier requires a UDP peer to derive its advertised address",
        ));
    };
    let peer = peer.socket_addr();
    if bound.is_ipv4() != peer.is_ipv4() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "wildcard UDP carrier and peer must use the same address family",
        ));
    }
    let unspecified = match peer {
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    };
    let probe = StdUdpSocket::bind(unspecified)?;
    probe.connect(peer)?;
    UdpDatagramAddr::try_from(SocketAddr::new(probe.local_addr()?.ip(), bound.port()))
        .map_err(invalid_input)
}

fn invalid_input(error: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, error)
}

impl Drop for BoundSockets {
    fn drop(&mut self) {
        for path in &self.unix_paths {
            remove_unix_path(path);
        }
    }
}

struct UnixPathCleanup {
    path: Option<PathBuf>,
}

impl UnixPathCleanup {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(mut self) -> PathBuf {
        self.path
            .take()
            .expect("new Unix path cleanup must remain armed")
    }
}

impl Drop for UnixPathCleanup {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            remove_unix_path(&path);
        }
    }
}

fn remove_unix_path(path: &Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => warn!(path = %path.display(), %error, "failed to remove Unix socket"),
    }
}

fn temporary_directory() -> Result<TempDir> {
    tempfile::Builder::new()
        .prefix("chrysalis-")
        .tempdir()
        .context("create private socket directory")
}

fn generated_path(directory: &TempDir, pid: Pid, role: &str) -> PathBuf {
    directory
        .path()
        .join(format!("{}-{role}.sock", format_pid(pid)))
}

async fn resolve_udp(authority: &str) -> Result<SocketAddr> {
    tokio::net::lookup_host(authority)
        .await
        .with_context(|| format!("resolve UDP carrier {authority}"))?
        .next()
        .with_context(|| format!("UDP carrier resolved no addresses: {authority}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_explicit_udp_advertisement() {
        let bound = "127.0.0.1:1234".parse().expect("parse bound address");
        let peer = CarrierAddr::Udp("udp://127.0.0.1:26600".parse().expect("parse peer address"));

        assert_eq!(
            advertised_udp_address(bound, Some(&peer)).expect("derive advertisement"),
            UdpDatagramAddr::try_from(bound).expect("bound address is an endpoint")
        );
    }

    #[test]
    fn rejects_ipv4_mapped_wildcard_udp_advertisement() {
        let bound = "[::ffff:0.0.0.0]:1234"
            .parse()
            .expect("parse bound address");
        let peer = CarrierAddr::Udp("udp://[::1]:26600".parse().expect("parse peer address"));

        assert!(advertised_udp_address(bound, Some(&peer)).is_err());
    }

    #[test]
    fn derives_wildcard_udp_advertisement_from_peer_route() {
        let bound = "0.0.0.0:1234".parse().expect("parse bound address");
        let peer = CarrierAddr::Udp("udp://127.0.0.1:26600".parse().expect("parse peer address"));

        assert_eq!(
            advertised_udp_address(bound, Some(&peer)).expect("derive advertisement"),
            "udp://127.0.0.1:1234"
                .parse()
                .expect("parse expected address")
        );
    }

    #[test]
    fn rejects_wildcard_udp_advertisement_for_another_address_family() {
        let bound = "[::]:1234".parse().expect("parse bound address");
        let peer = CarrierAddr::Udp("udp://127.0.0.1:26600".parse().expect("parse peer address"));

        assert!(advertised_udp_address(bound, Some(&peer)).is_err());
    }

    #[test]
    fn rejects_wildcard_udp_advertisement_without_a_peer() {
        let bound = "[::]:1234".parse().expect("parse bound address");

        assert!(advertised_udp_address(bound, None).is_err());
    }

    #[tokio::test]
    async fn removes_helper_socket_when_udp_binding_fails_late() {
        let pid = Pid::from_bytes([0xa5; 16]);
        let helper_directory = temporary_directory().expect("create helper directory");
        let helper_path = generated_path(&helper_directory, pid, "unix-helper");

        assert!(
            BoundSockets::bind_udp_with_helper("0.0.0.0:0", pid, None, helper_directory)
                .await
                .is_err()
        );
        assert!(!helper_path.exists());
    }
}
