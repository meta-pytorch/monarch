# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""cuDNN fused convolution operators shared by fused BF16 and FP8 inference."""

from __future__ import annotations

import torch
import torch.nn as nn


def fused_convolutions_available() -> bool:
    """Return whether this PyTorch build has cuDNN's conv+ReLU and conv+add+ReLU ops."""

    return hasattr(torch.ops.aten, "cudnn_convolution_relu") and hasattr(
        torch.ops.aten, "cudnn_convolution_add_relu"
    )


def convolution_relu(inputs: torch.Tensor, convolution: nn.Conv2d) -> torch.Tensor:
    """Return ReLU(convolution(inputs)) from one cuDNN call.

    ``inputs`` and the convolution's weight and optional bias must be CUDA
    tensors of one dtype; channels-last inputs give the fastest kernels.
    """

    return torch.ops.aten.cudnn_convolution_relu.default(
        inputs,
        convolution.weight,
        convolution.bias,
        list(convolution.stride),
        list(convolution.padding),
        list(convolution.dilation),
        convolution.groups,
    )


def convolution_add_relu(
    inputs: torch.Tensor,
    convolution: nn.Conv2d,
    residual: torch.Tensor,
) -> torch.Tensor:
    """Return ReLU(convolution(inputs) + residual) from one cuDNN call.

    ``residual`` has the convolution's output shape; device and dtype rules
    match ``convolution_relu``.
    """

    return torch.ops.aten.cudnn_convolution_add_relu.default(
        inputs,
        convolution.weight,
        residual,
        1.0,
        convolution.bias,
        list(convolution.stride),
        list(convolution.padding),
        list(convolution.dilation),
        convolution.groups,
    )
