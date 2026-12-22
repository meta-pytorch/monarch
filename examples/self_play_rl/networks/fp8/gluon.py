# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Hopper (SM90) Gluon kernel for the FP8 plane-layout 3x3 convolution.

It computes exactly what ``triton_kernels.conv3x3`` computes, faster on H100: it is
persistent (one CTA per SM) and warp specialized. One loader warp streams every
tile's 9 taps x channel chunks through a TMA ring in tile order; two consumer
warpgroups take alternate tiles. A turn barrier makes their main loops strictly
alternate, so one consumer's epilogue (scale, bias, residual, ReLU, padding mask,
stores) runs while the other issues tensor-core MMAs. Strict alternation also keeps
each consumer within one phase of the ring barriers, which parity waits require.

Import only on SM90 GPUs: ``warpgroup_mma`` does not exist on other architectures.
"""

from __future__ import annotations

import torch
import triton
import triton.experimental.gluon.language as gl
from triton.experimental import gluon
from triton.experimental.gluon.language.nvidia.hopper import (
    fence_async_shared,
    mbarrier,
    tma,
    warpgroup_mma,
    warpgroup_mma_wait,
)
from triton.experimental.gluon.nvidia.hopper import TensorDescriptor

# Gluon requires gl.constexpr annotations on layout objects and constexpr
# arithmetic that pyrefly cannot model; those lines carry narrow ignores.
_BLOCK_M = 128
_STAGES = 5
_CONSUMER_REGISTERS = 232
_LOADER_REGISTERS = 40


@gluon.jit
def _loader(
    x_desc,
    w_desc,
    a_ring,
    b_ring,
    ready,
    empty,
    num_tiles,
    C: gl.constexpr,
    H: gl.constexpr,
    W: gl.constexpr,
    BLOCK_M: gl.constexpr,
    BLOCK_N: gl.constexpr,
    BLOCK_K: gl.constexpr,
    STAGES: gl.constexpr,
    NUM_N: gl.constexpr,
):
    PW: gl.constexpr = W + 1
    KC: gl.constexpr = C // BLOCK_K
    PLANE: gl.constexpr = H * (W + 1)
    TPI: gl.constexpr = (PLANE + BLOCK_M - 1) // BLOCK_M
    layout3: gl.constexpr = gl.NVMMASharedLayout(  # pyrefly: ignore[bad-assignment]
        swizzle_byte_width=128, element_bitwidth=8, rank=3
    )
    step = 0

    for tile in range(gl.program_id(0), num_tiles, gl.num_programs(0)):
        mt = tile // NUM_N
        image = mt // TPI
        m0 = (mt % TPI) * BLOCK_M
        n0 = (tile % NUM_N) * BLOCK_N  # pyrefly: ignore[unsupported-operation]

        for i in range(9 * KC):
            tap = i // KC
            k0 = (i % KC) * BLOCK_K  # pyrefly: ignore[unsupported-operation]
            shift = (tap // 3 - 1) * PW + (tap % 3 - 1)
            stage = step % STAGES  # pyrefly: ignore[unsupported-operation]
            mbarrier.wait(empty.index(stage), ((step // STAGES) & 1) ^ 1)
            mbarrier.expect(
                ready.index(stage),
                x_desc.block_type.nbytes + w_desc.block_type.nbytes,
            )
            tma.async_copy_global_to_shared(
                x_desc,
                [image, m0 + shift, k0],
                ready.index(stage),
                a_ring.index(stage)._reinterpret(
                    gl.float8e4nv, [1, BLOCK_M, BLOCK_K], layout3
                ),
            )
            tma.async_copy_global_to_shared(
                w_desc, [n0, tap * C + k0], ready.index(stage), b_ring.index(stage)
            )
            step += 1


@gluon.jit
def _consumer(
    consumer: gl.constexpr,
    turn,
    a_ring,
    b_ring,
    ready,
    empty,
    res_ptr,
    out16_ptr,
    out8_ptr,
    scale_ptr,
    bias_ptr,
    out_inv_scale,
    num_tiles,
    H: gl.constexpr,
    W: gl.constexpr,
    C: gl.constexpr,
    K: gl.constexpr,
    BLOCK_M: gl.constexpr,
    BLOCK_N: gl.constexpr,
    BLOCK_K: gl.constexpr,
    STAGES: gl.constexpr,
    NUM_N: gl.constexpr,
    HAS_RES: gl.constexpr,
    WRITE_BF16: gl.constexpr,
    WRITE_FP8: gl.constexpr,
):
    PW: gl.constexpr = W + 1
    KSTEPS: gl.constexpr = 9 * (C // BLOCK_K)
    acc_layout: gl.constexpr = (
        gl.NVMMADistributedLayout(  # pyrefly: ignore[bad-assignment]
            version=[3, 0],
            warps_per_cta=[4, 1],
            instr_shape=[16, BLOCK_N, 32],  # pyrefly: ignore[bad-argument-type]
        )
    )
    # pyrefly: ignore[bad-assignment]
    epilogue: gl.constexpr = gl.BlockedLayout([1, 8], [4, 8], [4, 1], [1, 0])
    programs = gl.num_programs(0)
    local_tile = consumer
    tile = gl.program_id(0) + consumer * programs

    PLANE: gl.constexpr = H * (W + 1)
    TPI: gl.constexpr = (PLANE + BLOCK_M - 1) // BLOCK_M
    while tile < num_tiles:
        mt = tile // NUM_N
        image = mt // TPI
        m0 = (mt % TPI) * BLOCK_M
        n0 = (tile % NUM_N) * BLOCK_N
        mbarrier.wait(turn.index(consumer), ((local_tile // 2) & 1) ^ (1 - consumer))
        acc = gl.zeros((BLOCK_M, BLOCK_N), gl.float32, acc_layout)
        step = local_tile * KSTEPS

        for i in range(KSTEPS):
            stage = step % STAGES
            mbarrier.wait(ready.index(stage), (step // STAGES) & 1)
            acc = warpgroup_mma(
                a_ring.index(stage),
                b_ring.index(stage).permute((1, 0)),
                acc,
                is_async=True,
            )
            acc, _, _ = warpgroup_mma_wait(
                1, deps=[acc, a_ring.index(stage), b_ring.index(stage)]
            )

            if i > 0:
                mbarrier.arrive(empty.index((step - 1) % STAGES), count=1)

            step += 1

        acc = warpgroup_mma_wait(0, deps=[acc])
        mbarrier.arrive(empty.index((step - 1) % STAGES), count=1)
        mbarrier.arrive(turn.index(1 - consumer), count=1)

        y = gl.convert_layout(acc, epilogue)
        # pyrefly: ignore[bad-argument-type]
        columns = n0 + gl.arange(0, BLOCK_N, layout=gl.SliceLayout(0, epilogue))
        # pyrefly: ignore[bad-argument-type]
        local = m0 + gl.arange(0, BLOCK_M, layout=gl.SliceLayout(1, epilogue))
        rows = image * PLANE + local
        offsets = gl.expand_dims(rows, 1) * K + gl.expand_dims(columns, 0)
        in_bounds = gl.expand_dims(local < PLANE, 1)
        y = y * gl.expand_dims(gl.load(scale_ptr + columns), 0)
        y = y + gl.expand_dims(gl.load(bias_ptr + columns), 0)

        if HAS_RES:
            y = y + gl.load(res_ptr + offsets, mask=in_bounds, other=0.0).to(gl.float32)

        y = gl.maximum(y, 0.0)
        inside = (local % PW) < W
        y = gl.where(gl.expand_dims(inside, 1), y, 0.0)

        if WRITE_BF16:
            gl.store(out16_ptr + offsets, y.to(gl.bfloat16), mask=in_bounds)

        if WRITE_FP8:
            quantized = gl.minimum(y * out_inv_scale, 448.0).to(gl.float8e4nv)
            gl.store(out8_ptr + offsets, quantized, mask=in_bounds)

        local_tile += 2
        tile += 2 * programs


@gluon.jit
def _consumer0(
    turn,
    a_ring,
    b_ring,
    ready,
    empty,
    res_ptr,
    out16_ptr,
    out8_ptr,
    scale_ptr,
    bias_ptr,
    out_inv_scale,
    num_tiles,
    H: gl.constexpr,
    W: gl.constexpr,
    C: gl.constexpr,
    K: gl.constexpr,
    BLOCK_M: gl.constexpr,
    BLOCK_N: gl.constexpr,
    BLOCK_K: gl.constexpr,
    STAGES: gl.constexpr,
    NUM_N: gl.constexpr,
    HAS_RES: gl.constexpr,
    WRITE_BF16: gl.constexpr,
    WRITE_FP8: gl.constexpr,
):
    _consumer(
        0, turn, a_ring, b_ring, ready, empty, res_ptr, out16_ptr, out8_ptr,
        scale_ptr, bias_ptr, out_inv_scale, num_tiles, H, W, C, K,
        BLOCK_M, BLOCK_N, BLOCK_K, STAGES, NUM_N, HAS_RES, WRITE_BF16, WRITE_FP8,
    )  # fmt: skip


@gluon.jit
def _consumer1(
    turn,
    a_ring,
    b_ring,
    ready,
    empty,
    res_ptr,
    out16_ptr,
    out8_ptr,
    scale_ptr,
    bias_ptr,
    out_inv_scale,
    num_tiles,
    H: gl.constexpr,
    W: gl.constexpr,
    C: gl.constexpr,
    K: gl.constexpr,
    BLOCK_M: gl.constexpr,
    BLOCK_N: gl.constexpr,
    BLOCK_K: gl.constexpr,
    STAGES: gl.constexpr,
    NUM_N: gl.constexpr,
    HAS_RES: gl.constexpr,
    WRITE_BF16: gl.constexpr,
    WRITE_FP8: gl.constexpr,
):
    _consumer(
        1, turn, a_ring, b_ring, ready, empty, res_ptr, out16_ptr, out8_ptr,
        scale_ptr, bias_ptr, out_inv_scale, num_tiles, H, W, C, K,
        BLOCK_M, BLOCK_N, BLOCK_K, STAGES, NUM_N, HAS_RES, WRITE_BF16, WRITE_FP8,
    )  # fmt: skip


@gluon.jit
def _conv3x3(
    x_desc,
    w_desc,
    res_ptr,
    out16_ptr,
    out8_ptr,
    scale_ptr,
    bias_ptr,
    out_inv_scale,
    num_tiles,
    H: gl.constexpr,
    W: gl.constexpr,
    C: gl.constexpr,
    K: gl.constexpr,
    BLOCK_M: gl.constexpr,
    BLOCK_N: gl.constexpr,
    BLOCK_K: gl.constexpr,
    STAGES: gl.constexpr,
    HAS_RES: gl.constexpr,
    WRITE_BF16: gl.constexpr,
    WRITE_FP8: gl.constexpr,
    CONSUMER_REGISTERS: gl.constexpr,
    LOADER_REGISTERS: gl.constexpr,
):
    NUM_N: gl.constexpr = K // BLOCK_N
    a_ring = gl.allocate_shared_memory(
        gl.float8e4nv,
        [STAGES, BLOCK_M, BLOCK_K],
        gl.NVMMASharedLayout(swizzle_byte_width=128, element_bitwidth=8, rank=2),
    )
    b_ring = gl.allocate_shared_memory(
        gl.float8e4nv, [STAGES, BLOCK_N, BLOCK_K], w_desc.layout
    )
    ready = gl.allocate_shared_memory(gl.int64, [STAGES, 1], mbarrier.MBarrierLayout())
    empty = gl.allocate_shared_memory(gl.int64, [STAGES, 1], mbarrier.MBarrierLayout())

    for stage in gl.static_range(STAGES):
        mbarrier.init(ready.index(stage), count=1)
        mbarrier.init(empty.index(stage), count=1)

    turn = gl.allocate_shared_memory(gl.int64, [2, 1], mbarrier.MBarrierLayout())
    mbarrier.init(turn.index(0), count=1)
    mbarrier.init(turn.index(1), count=1)
    fence_async_shared()
    # Constexpr arguments must be passed in tuple literals; a tuple variable drops them.
    gl.warp_specialize(
        [
            (
                _consumer0,
                (
                    turn, a_ring, b_ring, ready, empty, res_ptr, out16_ptr, out8_ptr,
                    scale_ptr, bias_ptr, out_inv_scale, num_tiles, H, W, C,
                    K, BLOCK_M, BLOCK_N, BLOCK_K, STAGES, NUM_N, HAS_RES, WRITE_BF16,
                    WRITE_FP8,
                ),
            ),
            (
                _consumer1,
                (
                    turn, a_ring, b_ring, ready, empty, res_ptr, out16_ptr, out8_ptr,
                    scale_ptr, bias_ptr, out_inv_scale, num_tiles, H, W, C,
                    K, BLOCK_M, BLOCK_N, BLOCK_K, STAGES, NUM_N, HAS_RES, WRITE_BF16,
                    WRITE_FP8,
                ),
            ),
            (
                _loader,
                (
                    x_desc, w_desc, a_ring, b_ring, ready, empty, num_tiles, C, H, W,
                    BLOCK_M, BLOCK_N, BLOCK_K, STAGES, NUM_N,
                ),
            ),
        ],
        [4, 1],
        [CONSUMER_REGISTERS, LOADER_REGISTERS],
    )  # fmt: skip


def conv3x3(
    inputs: torch.Tensor,
    weight: torch.Tensor,
    scale: torch.Tensor,
    bias: torch.Tensor,
    board_size: int,
    out_inv_scale: float,
    *,
    block_k: int,
    block_n: int,
    residual: torch.Tensor | None,
    out_bf16: torch.Tensor | None,
    out_fp8: torch.Tensor | None,
) -> None:
    """Run one FP8 plane-layout 3x3 convolution; contract of ``triton_kernels.conv3x3``.

    ``inputs`` must be FP8 and ``block_k`` 128 (the 128-byte swizzle needs it).
    """

    rows, channels = inputs.shape
    outputs = weight.shape[0]
    plane = board_size * (board_size + 1)
    images = rows // plane
    num_tiles = images * triton.cdiv(plane, _BLOCK_M) * (outputs // block_n)
    sms = torch.cuda.get_device_properties(inputs.device).multi_processor_count
    x_desc = TensorDescriptor.from_tensor(
        inputs.view(images, plane, channels),
        [1, _BLOCK_M, block_k],
        gl.NVMMASharedLayout(swizzle_byte_width=128, element_bitwidth=8, rank=3),
    )
    w_desc = TensorDescriptor.from_tensor(
        weight,
        [block_n, block_k],
        gl.NVMMASharedLayout.get_default_for([block_n, block_k], gl.float8e4nv),
    )
    _conv3x3[(min(sms, num_tiles),)](
        x_desc,
        w_desc,
        residual,
        out_bf16,
        out_fp8,
        scale,
        bias,
        out_inv_scale,
        num_tiles,
        board_size,
        board_size,
        channels,
        outputs,
        _BLOCK_M,
        block_n,
        block_k,
        _STAGES,
        residual is not None,
        out_bf16 is not None,
        out_fp8 is not None,
        _CONSUMER_REGISTERS,
        _LOADER_REGISTERS,
        num_warps=4,
    )
