/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! AMD Pensando (ionic) domain strategy for [`IbvDomainImpl`].

use std::sync::Arc;

use super::domain::IbvDomain;
use super::domain::IbvDomainImpl;
use super::primitives::IbvConfig;
use super::primitives::IbvContext;
use super::primitives::IbvCq;
use super::primitives::IbvDeviceInfo;
use super::queue_pair::IbvQueuePair;
use super::queue_pair::RCQueuePair;

/// ionic [`IbvDomainImpl`]. Standard RoCE v2 RC queue pairs over plain
/// ibverbs, and the default host (`ibv_reg_mr`) / device-memory
/// (`ibv_reg_dmabuf_mr`) MR registration; ionic has no device-specific
/// memory-key binding to add (unlike mlx5dv indirect mkeys).
// TODO(ionic): bring-up runs with PyTorch expandable_segments:False. With it
// True, GPU tensors come from HIP's VMM allocator and registering them for RDMA
// currently fails:
//   * [fixed on ROCm >= 10.0] HIP returned a cached, HIP-owned dmabuf fd per
//     allocation; monarch closed it, so the next export returned a dead fd
//     (EBADF).
//   * [still open] a VMM export spanning >1 chunk ignores the requested size
//     and covers only the first chunk, so tensors larger than a chunk (~20 MiB)
//     fail ibv_reg_dmabuf_mr with EINVAL (ROCm/clr rocmemory.cpp).
// Enabling True needs the multi-mapping case handled (fail-loud or per-mapping
// registration). Downstream PR.
#[derive(Debug)]
pub struct IonicDomain;

/// First AMD AINIC firmware whose RDMA READ places data in GPU (dmabuf)
/// memory, as (major, minor, patch, build) of `1.117.5-a-196`.
///
/// Older firmware (e.g. 1.117.1-a-63) completes such a READ with
/// `IBV_WC_SUCCESS` but writes nothing to the destination, so a transfer
/// would "succeed" with the destination unchanged. Rather than move data that
/// might silently be missing, ionic queue pairs refuse to come up on that
/// firmware.
const MIN_READ_INTO_GPU_FW: (u32, u32, u32, u32) = (1, 117, 5, 196);
const MIN_READ_INTO_GPU_FW_STR: &str = "1.117.5-a-196";

/// Parses an AINIC firmware version (`ibv_query_device` `fw_ver`) such as
/// `1.117.5-a-196` or `1.125.0` into (major, minor, patch, build); a missing
/// build number counts as 0. Returns `None` for any other format.
fn parse_ainic_fw(fw: &str) -> Option<(u32, u32, u32, u32)> {
    let (base, build) = match fw.trim().split_once('-') {
        Some((base, rest)) => (base, rest.rsplit('-').next()?.parse().ok()?),
        None => (fw.trim(), 0),
    };
    let mut parts = base.split('.').map(|p| p.parse::<u32>().ok());
    let version = (parts.next()??, parts.next()??, parts.next()??, build);
    parts.next().is_none().then_some(version)
}

/// Errors if `fw` is AINIC firmware known to lose RDMA READ data into GPU
/// memory. A version that doesn't parse is allowed with a warning: its
/// behaviour is unknown, and refusing it would block newer version formats.
fn check_read_into_gpu_fw(device: &str, fw: &str) -> anyhow::Result<()> {
    match parse_ainic_fw(fw) {
        Some(version) if version < MIN_READ_INTO_GPU_FW => anyhow::bail!(
            "ionic device {device} runs AINIC firmware {fw}, older than {MIN_READ_INTO_GPU_FW_STR}: \
             RDMA READs into GPU memory on this firmware complete successfully but deliver no \
             data, so monarch refuses to use this NIC. Update the AINIC firmware/driver \
             (>= {MIN_READ_INTO_GPU_FW_STR}, ionic_rdma 26.08.17.001)."
        ),
        Some(_) => Ok(()),
        None => {
            tracing::warn!(
                device,
                fw,
                "unrecognized AINIC firmware version; cannot verify that RDMA READ into GPU \
                 memory works (needs >= {MIN_READ_INTO_GPU_FW_STR})"
            );
            Ok(())
        }
    }
}

/// Lowers `config`'s scatter/gather caps to the device's `max_sge`. A
/// non-positive `max_sge` (an unqueried device) leaves `config` unchanged.
fn fit_sge_to_device(config: &mut IbvConfig, max_sge: i32) {
    if let Ok(max_sge) = u32::try_from(max_sge)
        && max_sge > 0
    {
        config.max_send_sge = config.max_send_sge.min(max_sge);
        config.max_recv_sge = config.max_recv_sge.min(max_sge);
    }
}

impl IbvDomainImpl for IonicDomain {
    type QueuePair = RCQueuePair;

    unsafe fn new(
        _context: &IbvContext,
        _device_info: &IbvDeviceInfo,
        _config: &IbvConfig,
    ) -> Self {
        IonicDomain
    }

    fn access_flags(&self) -> i32 {
        // The device reports `ATOMIC_GLOB`, so grant remote atomics like mlx5.
        (rdmaxcel_sys::ibv_access_flags::IBV_ACCESS_LOCAL_WRITE
            | rdmaxcel_sys::ibv_access_flags::IBV_ACCESS_REMOTE_WRITE
            | rdmaxcel_sys::ibv_access_flags::IBV_ACCESS_REMOTE_READ
            | rdmaxcel_sys::ibv_access_flags::IBV_ACCESS_REMOTE_ATOMIC)
            .0 as i32
    }

    /// Builds an [`RCQueuePair`] after fitting the scatter/gather caps to the
    /// device. `IonicDevice::apply_config_defaults` already does this, but the
    /// manager seeds those defaults only when it spawns without an explicit
    /// config, and one explicit [`IbvConfig`] is shared by every ibverbs
    /// backend. Its generic default of 30 SGEs would fail `ibv_create_qp`
    /// here (ionic `max_sge` is 8).
    unsafe fn create_queue_pair(
        domain: &IbvDomain<Self>,
        config: &IbvConfig,
        cq: Arc<IbvCq>,
    ) -> anyhow::Result<RCQueuePair> {
        if domain.as_ptr().is_null() {
            anyhow::bail!("cannot create a queue pair on a null protection domain");
        }
        let info = domain.device_info();
        check_read_into_gpu_fw(info.name(), info.fw_ver())?;
        let mut config = config.clone();
        fit_sge_to_device(&mut config, domain.device_info().max_sge());
        // SAFETY: `domain` holds a live PD (null was rejected above) and `cq` a
        // live queue on its context, per this method's contract, which is what
        // `IbvQueuePair::new` requires.
        unsafe { RCQueuePair::new(domain, config, Arc::clone(&cq), cq) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ainic_firmware_versions() {
        assert_eq!(parse_ainic_fw("1.117.5-a-196"), Some((1, 117, 5, 196)));
        assert_eq!(parse_ainic_fw("1.117.1-a-63"), Some((1, 117, 1, 63)));
        assert_eq!(parse_ainic_fw("1.125.0"), Some((1, 125, 0, 0)));
        assert_eq!(parse_ainic_fw(" 1.130.9-a-3\n"), Some((1, 130, 9, 3)));
        assert_eq!(parse_ainic_fw(""), None);
        assert_eq!(parse_ainic_fw("1.117"), None);
        assert_eq!(parse_ainic_fw("1.117.5.2"), None);
        assert_eq!(parse_ainic_fw("1.117.5-a-x"), None);
        assert_eq!(parse_ainic_fw("28.43.2026"), Some((28, 43, 2026, 0)));
    }

    #[test]
    fn refuses_firmware_that_drops_reads_into_gpu() {
        for fw in ["1.117.1-a-63", "1.117.5-a-147", "1.117.4"] {
            let err = check_read_into_gpu_fw("ionic_0", fw)
                .unwrap_err()
                .to_string();
            assert!(err.contains("ionic_0") && err.contains(fw), "{err}");
            assert!(err.contains(MIN_READ_INTO_GPU_FW_STR), "{err}");
        }
    }

    #[test]
    fn accepts_fixed_and_unrecognized_firmware() {
        for fw in [
            "1.117.5-a-196",
            "1.117.5-a-200",
            "1.125.0",
            "1.130.2-a-11",
            "vendor-build",
        ] {
            assert!(check_read_into_gpu_fw("ionic_0", fw).is_ok(), "{fw}");
        }
    }
}
