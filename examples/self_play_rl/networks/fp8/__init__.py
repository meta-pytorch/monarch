# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""FP8 (e4m3) Triton inference for fused residual policy-value networks on Hopper GPUs.

This is an advanced, optional path; training and the default BF16 inference do not
use it. ``networks.build_inference(model, fp8_calibration=...)`` is the entry point.

The trunk keeps activations in a plane layout: image ``n``, row ``r``, column ``c`` is
row ``(n * H + r) * (W + 1) + c`` of an ``[rows, channels]`` matrix, and column ``W``
of every row is zero. Kernels view the matrix as ``[N, H * (W + 1), channels]``
through 3-D TMA descriptors, so each 3x3 tap is a row shift inside one image plane:
the zero column supplies the left and right padding, and TMA's zero fill outside a
plane supplies the top and bottom padding. Every operand tile is a plain TMA load.
The cost is ``(W + 1) / W`` extra rows plus tile rounding per image (6% on 19x19).

Each residual block runs two FP8 implicit-GEMM convolutions. Weights use one scale
per output channel; activations use one static scale per tensor from calibration.
The residual stream stays BF16; the second convolution of a block writes it and
an FP8 copy that feeds the next block. The stem runs the same kernel with BF16
operands, and the 1x1 policy/value convolutions read the plane layout directly.
On SM90 the block convolutions use the warp-specialized Gluon kernel in
``gluon.py``; elsewhere they use the Triton kernel in ``triton_kernels.py``. Both
produce identical results. ``inference.py`` holds the host side: weight
quantization, calibration, and kernel launch order.

This module imports no Triton, so CPU-only installs can import it; the kernels
and ``inference.py`` need Triton.
"""

from __future__ import annotations

import math

import torch
import torch.nn as nn

from ..fused_ops import fused_convolutions_available

# The stem kernel tiles all input planes in one TMA box, at most 256 elements wide.
_STEM_MAX_CHANNELS = 256


def fp8_inference_supported(device: torch.device) -> bool:
    """Return whether ``device`` is a CUDA GPU with FP8 tensor cores and TMA (SM90+).

    Also returns False when Triton or its TMA tensor descriptors are not installed.
    """

    if device.type != "cuda":
        return False

    try:
        import triton  # noqa: F401
        from triton.tools.tensor_descriptor import TensorDescriptor  # noqa: F401
    except ImportError:
        return False

    return torch.cuda.get_device_capability(device) >= (9, 0)


def fp8_inference_problem(stem: nn.Conv2d, board_cells: int) -> str | None:
    """Return why a network with this stem and board cannot use the FP8 kernels, or None.

    ``stem`` is the trunk's first 3x3 convolution and ``board_cells`` the number of
    board points. Checks the device (SM90+, see ``fp8_inference_supported``),
    cuDNN fused convolutions, a square board, a power-of-two trunk width of at
    least 32, and at most 256 input planes. Reads only shapes and the device.
    """

    device = stem.weight.device

    if not fp8_inference_supported(device):
        return f"FP8 inference needs an SM90+ CUDA device, got {device}"

    if not fused_convolutions_available():
        return "FP8 inference needs cuDNN fused convolution operators"

    if math.isqrt(board_cells) ** 2 != board_cells:
        return "FP8 inference supports square boards only"

    channels, input_channels = stem.weight.shape[:2]

    if channels < 32 or channels & (channels - 1):
        return f"FP8 inference needs a power-of-two trunk width of at least 32, got {channels}"

    if input_channels > _STEM_MAX_CHANNELS:
        return (
            f"FP8 inference supports at most {_STEM_MAX_CHANNELS} input planes, "
            f"got {input_channels}"
        )

    return None


def check_fp8_inference(stem: nn.Conv2d, board_cells: int, margin: float) -> None:
    """Raise ValueError unless ``fp8_inference_problem`` accepts the network and ``margin >= 1``.

    The check runs before any FP8 setup work.
    """

    if (problem := fp8_inference_problem(stem, board_cells)) is not None:
        raise ValueError(problem)

    if margin < 1.0:
        raise ValueError("FP8 calibration margin must be at least 1")
