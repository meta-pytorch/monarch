# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Triton kernels and launchers for FP8 plane-layout inference (see the package docs).

Each launcher takes plane-layout matrices: ``[N * H * (W + 1), channels]`` row-major
tensors for one batch of ``N`` square ``board_size`` boards. Kernels compile on the
first launch for each shape.
"""

from __future__ import annotations

import torch
import triton
import triton.language as tl
from triton.tools.tensor_descriptor import TensorDescriptor

_TILE_ROWS = 128
_HEAD_ROWS = 64


@triton.jit
def _conv3x3_kernel(
    x_desc,
    w_desc,
    scale_ptr,
    bias_ptr,
    res_desc,
    out16_desc,
    out8_desc,
    out_inv_scale,
    C: tl.constexpr,
    K: tl.constexpr,
    H: tl.constexpr,
    W: tl.constexpr,
    HAS_RES: tl.constexpr,
    WRITE_BF16: tl.constexpr,
    WRITE_FP8: tl.constexpr,
    BLOCK_M: tl.constexpr,
    BLOCK_N: tl.constexpr,
    BLOCK_K: tl.constexpr,
):
    PW: tl.constexpr = W + 1
    PLANE: tl.constexpr = H * (W + 1)
    TPI: tl.constexpr = (PLANE + BLOCK_M - 1) // BLOCK_M
    KC: tl.constexpr = C // BLOCK_K
    num_n: tl.constexpr = K // BLOCK_N
    mt = tl.program_id(0) // num_n
    image = mt // TPI
    m0 = (mt % TPI) * BLOCK_M
    n0 = (tl.program_id(0) % num_n) * BLOCK_N
    acc = tl.zeros((BLOCK_M, BLOCK_N), dtype=tl.float32)

    for i in tl.range(0, 9 * KC):
        tap = i // KC
        k0 = (i % KC) * BLOCK_K
        shift = (tap // 3 - 1) * PW + (tap % 3 - 1)
        a = x_desc.load([image, m0 + shift, k0]).reshape(BLOCK_M, BLOCK_K)
        b = w_desc.load([n0, tap * C + k0])
        acc = tl.dot(a, b.T, acc)

    offs_n = n0 + tl.arange(0, BLOCK_N)
    y = acc * tl.load(scale_ptr + offs_n)[None, :]
    y += tl.load(bias_ptr + offs_n)[None, :]

    if HAS_RES:
        y += res_desc.load([image, m0, n0]).reshape(BLOCK_M, BLOCK_N).to(tl.float32)

    y = tl.maximum(y, 0.0)
    inside = ((m0 + tl.arange(0, BLOCK_M)) % PW) < W
    y = tl.where(inside[:, None], y, 0.0)

    if WRITE_BF16:
        out16_desc.store(
            [image, m0, n0], y.to(tl.bfloat16).reshape(1, BLOCK_M, BLOCK_N)
        )

    if WRITE_FP8:
        q = tl.minimum(y * out_inv_scale, 448.0)
        out8_desc.store(
            [image, m0, n0], q.to(tl.float8e4nv).reshape(1, BLOCK_M, BLOCK_N)
        )


@triton.jit
def _pack_input_kernel(
    enc_ptr,
    out_ptr,
    rows_total,
    CIN: tl.constexpr,
    CPAD: tl.constexpr,
    H: tl.constexpr,
    W: tl.constexpr,
    BLOCK: tl.constexpr,
):
    PW: tl.constexpr = W + 1
    PLANE: tl.constexpr = H * (W + 1)
    rows = tl.program_id(0) * BLOCK + tl.arange(0, BLOCK)
    cell = rows % PLANE
    r = cell // PW
    c = cell % PW
    inside = (rows < rows_total) & (c < W)
    source = (rows // PLANE) * (H * W) + r * W + c
    channels = tl.arange(0, CPAD)
    values = tl.load(
        enc_ptr + source[:, None] * CIN + channels[None, :],
        mask=inside[:, None] & (channels[None, :] < CIN),
        other=0.0,
    )
    tl.store(
        out_ptr + rows[:, None] * CPAD + channels[None, :],
        values.to(tl.bfloat16),
        mask=(rows < rows_total)[:, None],
    )


@triton.jit
def _heads_1x1_kernel(
    x_ptr,
    w_ptr,
    b_ptr,
    out_ptr,
    rows_total,
    C: tl.constexpr,
    OUT: tl.constexpr,
    H: tl.constexpr,
    W: tl.constexpr,
    BLOCK: tl.constexpr,
):
    PW: tl.constexpr = W + 1
    PLANE: tl.constexpr = H * (W + 1)
    rows = tl.program_id(0) * BLOCK + tl.arange(0, BLOCK)
    cell = rows % PLANE
    r = cell // PW
    c = cell % PW
    inside = (rows < rows_total) & (c < W)
    channels = tl.arange(0, C)
    x = tl.load(
        x_ptr + rows[:, None] * C + channels[None, :],
        mask=inside[:, None],
        other=0.0,
    ).to(tl.float32)
    destination = (rows // PLANE) * (OUT * H * W) + r * W + c

    for j in tl.static_range(OUT):
        weights = tl.load(w_ptr + j * C + channels)
        y = tl.sum(x * weights[None, :], axis=1) + tl.load(b_ptr + j)
        tl.store(out_ptr + destination + j * (H * W), tl.maximum(y, 0.0), mask=inside)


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
    """Run one plane-layout 3x3 convolution with a fused epilogue.

    ``inputs`` is ``[rows, C]`` (FP8 or BF16) and ``weight`` is ``[K, 9 * C]``
    tap-major of the same dtype. The epilogue computes
    ``ReLU(acc * scale[k] + bias[k] (+ residual))`` in fp32 (``scale`` and
    ``bias`` are fp32 ``[K]``), zeroes the padding column, and writes BF16 to
    ``out_bf16`` and/or ``min(y * out_inv_scale, 448)`` as FP8 to ``out_fp8``
    (both ``[rows, K]``). ``block_k`` divides C and ``block_n`` divides K.
    """

    rows, channels = inputs.shape
    outputs = weight.shape[0]
    plane = board_size * (board_size + 1)
    images = rows // plane

    def descriptor(
        tensor: torch.Tensor | None, shape: list[int]
    ) -> TensorDescriptor | None:
        if tensor is None:
            return None

        if len(shape) == 3:
            tensor = tensor.view(images, plane, tensor.shape[1])

        return TensorDescriptor.from_tensor(tensor, shape)

    _conv3x3_kernel[(images * triton.cdiv(plane, _TILE_ROWS) * (outputs // block_n),)](
        descriptor(inputs, [1, _TILE_ROWS, block_k]),
        descriptor(weight, [block_n, block_k]),
        scale,
        bias,
        descriptor(residual, [1, _TILE_ROWS, block_n]),
        descriptor(out_bf16, [1, _TILE_ROWS, block_n]),
        descriptor(out_fp8, [1, _TILE_ROWS, block_n]),
        out_inv_scale,
        channels,
        outputs,
        board_size,
        board_size,
        residual is not None,
        out_bf16 is not None,
        out_fp8 is not None,
        BLOCK_M=_TILE_ROWS,
        BLOCK_N=block_n,
        BLOCK_K=block_k,
        num_stages=3 if block_k >= 64 else 6,
        num_warps=4,
    )


def pack_input(encoded: torch.Tensor, packed: torch.Tensor, board_size: int) -> None:
    """Write channels-last ``encoded`` [N, C_in, H, W] (any float dtype) into BF16 plane layout.

    ``packed`` is ``[N * H * (W + 1), C_pad]`` with a power-of-two ``C_pad >= C_in``;
    padding channels and the padding column are written as zeros.
    """

    rows, padded_channels = packed.shape
    _pack_input_kernel[(triton.cdiv(rows, _TILE_ROWS),)](
        encoded,
        packed,
        rows,
        encoded.shape[1],
        padded_channels,
        board_size,
        board_size,
        BLOCK=_TILE_ROWS,
    )


def heads_1x1(
    hidden: torch.Tensor,
    weight: torch.Tensor,
    bias: torch.Tensor,
    heads: torch.Tensor,
    board_size: int,
) -> None:
    """Write ReLU(1x1 convolution) of plane-layout BF16 ``hidden`` into ``heads``.

    ``hidden`` is ``[rows, C]`` with power-of-two C; ``weight`` is fp32 ``[OUT, C]``
    and ``bias`` fp32 ``[OUT]``. ``heads`` is fp32 ``[N, OUT, H * W]`` in the
    ordinary (unpadded) board layout.
    """

    rows, channels = hidden.shape
    _heads_1x1_kernel[(triton.cdiv(rows, _HEAD_ROWS),)](
        hidden,
        weight,
        bias,
        heads,
        rows,
        channels,
        weight.shape[0],
        board_size,
        board_size,
        BLOCK=_HEAD_ROWS,
    )
